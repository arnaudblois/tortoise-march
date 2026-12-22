"""Exercise schema metadata through generation, replay, and real PostgreSQL."""

import importlib
import sys
import textwrap
from pathlib import Path

import asyncpg
import pytest
from tortoise import Tortoise
from tortoise.backends.base.executor import EXECUTOR_CACHE
from tortoise.exceptions import IntegrityError

from tests.conftest import DATABASE_URL
from tortoisemarch.differ import diff_states
from tortoisemarch.exceptions import InvalidMigrationError, NotReversibleMigrationError
from tortoisemarch.extractor import extract_project_state
from tortoisemarch.loader import load_migration_state
from tortoisemarch.makemigrations import makemigrations
from tortoisemarch.migrate import migrate
from tortoisemarch.model_state import ProjectState
from tortoisemarch.operations import physical_fk_constraint_name
from tortoisemarch.schema_editor import PostgresSchemaEditor

pytestmark = pytest.mark.postgres


@pytest.fixture
def project(tmp_path, monkeypatch):
    """Use a new model module and migration directory for each scenario."""
    monkeypatch.syspath_prepend(str(tmp_path))
    EXECUTOR_CACHE.clear()
    config = {
        "connections": {"default": DATABASE_URL},
        "apps": {"models": {"models": ["models"], "default_connection": "default"}},
    }
    migrations = tmp_path / "migrations"

    async def generate(source):
        (tmp_path / "models.py").write_text(textwrap.dedent(source))
        for cache in (tmp_path / "__pycache__").glob("models.*.pyc"):
            cache.unlink()
        sys.modules.pop("models", None)
        EXECUTOR_CACHE.clear()
        importlib.invalidate_caches()
        await makemigrations(tortoise_conf=config, location=migrations)
        return importlib.import_module("models")

    return config, migrations, generate


async def assert_stable(config, migrations):
    """Ensure generated code round-trips and unchanged models produce no diff."""
    state = load_migration_state(migrations)
    assert ProjectState.from_dict(state.to_dict()) == state
    await Tortoise.init(config=config)
    assert diff_states(state, extract_project_state()) == []
    await Tortoise.close_connections()
    await makemigrations(tortoise_conf=config, location=migrations, check_only=True)


async def _assert_initial_field_fidelity(module) -> int:
    """Check generated IDs, inserted defaults and the actual PostgreSQL column types."""
    conn = Tortoise.get_connection("default")
    await conn.execute_script(
        "ALTER TABLE entry ALTER COLUMN id RESTART WITH 2147483648;",
    )
    first = await module.Entry.create(big_number=2**40)
    second = await module.Entry.create(big_number=2**40 + 1)
    assert first.id == 2**31
    assert second.id == 2**31 + 1
    assert first.amount == 7  # noqa: PLR2004
    assert first.zero == 0
    assert first.enabled is False
    assert first.expression == 5  # noqa: PLR2004
    assert first.label == "O'Reilly"
    assert first.empty == ""
    assert first.created
    assert first.updated
    assert first.database_time
    assert first.data == {"items": []}
    assert str(first.price) == "3.14"
    assert first.day.isoformat() == "2026-12-18"
    assert str(first.token) == "12345678-1234-5678-1234-567812345678"
    assert (await module.Small.create()).id != (await module.Small.create()).id
    assert (await module.Implicit.create()).id != (await module.Implicit.create()).id
    manual_id = 99
    assert (await module.Manual.create(id=manual_id)).id == manual_id
    assert (await module.Uuid.create()).id is not None
    _, rows = await conn.execute_query(
        "SELECT column_name, data_type, is_identity FROM information_schema.columns "
        "WHERE table_name='entry'",
    )
    columns = {
        row["column_name"]: (row["data_type"], row["is_identity"]) for row in rows
    }
    assert columns["id"] == ("bigint", "YES")
    assert columns["big_number"] == (
        "bigint",
        "NO",
    )
    return first.id


async def test_generated_fields_defaults_and_timestamps(project):
    """Verify field declarations, defaults, migration and rollback."""
    config, migrations, generate = project
    model_source = """
        from tortoise import fields, models
        from datetime import date
        from decimal import Decimal
        from uuid import UUID
        from tortoise.fields.db_defaults import Now, SqlDefault
        class Wide(fields.BigIntField):
            pass
        class Token(fields.UUIDField):
            pass
        class Entry(models.Model):
            id = Wide(primary_key=True)
            big_number = Wide()
            amount = fields.IntField(default=7, db_default=42)
            zero = fields.IntField(db_default=0)
            negative = fields.IntField(db_default=-9)
            enabled = fields.BooleanField(db_default=False)
            label = fields.CharField(max_length=32, db_default="O'Reilly")
            empty = fields.CharField(max_length=32, db_default="")
            expression = fields.IntField(db_default=SqlDefault("2 + 3"))
            created = fields.DatetimeField(auto_now_add=True)
            updated = fields.DatetimeField(auto_now=True)
            database_time = fields.DatetimeField(db_default=Now())
            optional = fields.IntField(null=True, db_default=None)
            data = fields.JSONField(db_default={"items": []})
            price = fields.DecimalField(
                max_digits=8, decimal_places=2, db_default=Decimal("3.14"),
            )
            day = fields.DateField(db_default=date(2026, 12, 18))
            token = fields.UUIDField(
                db_default=UUID("12345678-1234-5678-1234-567812345678"),
            )
        class Small(models.Model):
            id = fields.SmallIntField(primary_key=True)
            value = fields.IntField(default=1)
        class Implicit(models.Model):
            value = fields.IntField(default=1)
        class Manual(models.Model):
            id = fields.IntField(primary_key=True, generated=False)
        class Uuid(models.Model):
            id = Token(primary_key=True)
    """
    module = await generate(model_source)
    sql = await migrate(config, migrations, sql=True)
    assert '"id" BIGINT GENERATED BY DEFAULT AS IDENTITY' in sql
    assert '"big_number" BIGINT NOT NULL' in sql
    assert "DEFAULT 42" in sql
    assert "DEFAULT 7" not in sql
    assert "DEFAULT FALSE" in sql
    assert "DEFAULT 'O''Reilly'" in sql
    await migrate(config, migrations)
    await Tortoise.init(config=config)
    first_id = await _assert_initial_field_fidelity(module)
    await Tortoise.close_connections()
    await assert_stable(config, migrations)

    # Only database-default and required-column metadata change. Existing rows
    # retain amount, and the added column backfills with a database default.
    source_v2 = model_source.replace("db_default=42", "db_default=43").replace(
        "big_number = Wide()",
        "big_number = Wide()\n            status = fields.IntField(db_default=9)",
    )
    module = await generate(source_v2)
    sql = await migrate(config, migrations, sql=True)
    assert "SET DEFAULT 43" in sql
    assert '"status" INTEGER NOT NULL DEFAULT 9' in sql
    await migrate(config, migrations)
    await Tortoise.init(config=config)
    conn = Tortoise.get_connection("default")
    assert (await module.Entry.get(id=first_id)).status == 9  # noqa: PLR2004
    row = await conn.execute_insert(
        "INSERT INTO entry (big_number, created, updated) "
        "VALUES (10, now(), now()) RETURNING amount, status",
        [],
    )
    assert tuple(row.values()) == (43, 9)
    await Tortoise.close_connections()
    await assert_stable(config, migrations)
    await generate(source_v2.replace("default=7, db_default=43", "default=7"))
    assert "DROP DEFAULT" in await migrate(config, migrations, sql=True)
    await migrate(config, migrations)
    await assert_stable(config, migrations)
    await migrate(config, migrations, target="0002")
    await Tortoise.init(config=config)
    conn = Tortoise.get_connection("default")
    _, rows = await conn.execute_query(
        "SELECT column_default FROM information_schema.columns "
        "WHERE table_name='entry' AND column_name='amount'",
    )
    assert rows[0]["column_default"] == "43"
    await Tortoise.close_connections()


async def test_foreign_key_physical_columns_and_constraint_changes(project):
    """Verify FK column mappings, constraint toggles, renames and rollback."""
    config, migrations, generate = project
    source = """
        from tortoise import fields, models
        from tortoise.migrations.constraints import UniqueConstraint
        class Parent(models.Model):
            id = fields.BigIntField(primary_key=True, source_field="parent_key")
            code = fields.CharField(
                max_length=16, unique=True, source_field="parent_code",
            )
        class Child(models.Model):
            parent = fields.ForeignKeyField(
                "models.Parent", source_field="parent_ref", related_name="children",
            )
            code = fields.OneToOneField(
                "models.Parent", to_field="code", source_field="code_ref",
                related_name="child_code", db_constraint=False,
            )
            class Meta:
                indexes = [("parent_id",)]
                constraints = [
                    UniqueConstraint(fields=("parent_id", "code"), name="pair_unique"),
                ]
    """
    module = await generate(source)
    sql = await migrate(config, migrations, sql=True)
    assert (
        '"parent_ref" BIGINT NOT NULL CONSTRAINT "child_parent_ref_fkey" '
        'REFERENCES "parent" ("parent_key")' in sql
    )
    assert '"code_ref" VARCHAR(16)' in sql
    assert 'REFERENCES "parent" ("parent_code")' not in sql
    assert 'UNIQUE ("parent_ref", "code_ref")' in sql
    await migrate(config, migrations)
    await Tortoise.init(config=config)
    parent = await module.Parent.create(code="one")
    child = await module.Child.create(parent=parent, code=parent)
    assert child.parent_id == parent.id
    await Tortoise.close_connections()
    await assert_stable(config, migrations)
    module = await generate(
        source.replace("parent_ref", "new_parent_ref").replace(
            "db_constraint=False",
            "db_constraint=True",
        ),
    )
    await migrate(config, migrations)
    await Tortoise.init(config=config)
    conn = Tortoise.get_connection("default")
    _, rows = await conn.execute_query(
        "SELECT pg_get_constraintdef(oid) AS definition FROM pg_constraint "
        "WHERE conrelid='child'::regclass AND contype='f'",
    )
    assert any(
        "FOREIGN KEY (new_parent_ref) REFERENCES parent(parent_key)"
        in row["definition"]
        for row in rows
    )
    assert any(
        "FOREIGN KEY (code_ref) REFERENCES parent(parent_code)" in row["definition"]
        for row in rows
    )
    assert (await module.Child.get(id=child.id)).parent_id == parent.id
    await Tortoise.close_connections()
    await assert_stable(config, migrations)
    # The target-column rename is reflected in the FK by PostgreSQL itself.
    module = await generate(
        source.replace("parent_ref", "new_parent_ref")
        .replace("db_constraint=False", "db_constraint=True")
        .replace("parent_key", "new_parent_key"),
    )
    await migrate(config, migrations)
    await assert_stable(config, migrations)
    await migrate(config, migrations, target="0001")
    await Tortoise.init(config=config)
    conn = Tortoise.get_connection("default")
    _, rows = await conn.execute_query("SELECT parent_ref, code_ref FROM child")
    assert rows[0]["parent_ref"] == parent.id
    assert rows[0]["code_ref"] == "one"
    await Tortoise.close_connections()


async def test_implicit_many_to_many_round_trip(project):
    """Exercise implicit association tables through creation, rename and rollback."""
    config, migrations, generate = project
    source = """
        from tortoise import fields, models
        class Category(models.Model):
            id = fields.UUIDField(primary_key=True, source_field="category_key")
        class Entry(models.Model):
            id = fields.BigIntField(primary_key=True)
            value = fields.IntField(default=1)
            categories = fields.ManyToManyField(
                "models.Category", related_name="entries", through="entry_categories",
                forward_key="cat_key", backward_key="entry_key",
            )
            friends = fields.ManyToManyField(
                "models.Entry", related_name="followers",
                unique=False, db_constraint=False,
            )
    """
    module = await generate(source)
    sql = await migrate(config, migrations, sql=True)
    assert 'CREATE TABLE "entry_categories"' in sql
    assert (
        '"entry_key" BIGINT NOT NULL CONSTRAINT "entry_categories_entry_key_fkey" '
        'REFERENCES "entry"' in sql
    )
    assert (
        '"cat_key" UUID NOT NULL CONSTRAINT "entry_categories_cat_key_fkey" '
        'REFERENCES "category" ("category_key")' in sql
    )
    assert sql.count("CREATE UNIQUE INDEX") == 1
    assert (
        'CREATE TABLE "entry_entry" ("entry_rel_id" BIGINT NOT NULL, '
        '"entry_id" BIGINT NOT NULL)' in sql
    )
    await migrate(config, migrations)
    await Tortoise.init(config=config)
    entry = await module.Entry.create()
    category = await module.Category.create()
    await entry.categories.add(category)
    await entry.friends.add(entry)
    assert (await entry.friends.all())[0].id == entry.id
    assert [row.id for row in await entry.categories.all()] == [category.id]
    assert [row.id for row in await category.entries.all()] == [entry.id]
    conn = Tortoise.get_connection("default")
    with pytest.raises(IntegrityError):
        await conn.execute_query(
            "INSERT INTO entry_categories VALUES ($1, $2)",
            [entry.id, category.id],
        )
    await Tortoise.close_connections()
    await assert_stable(config, migrations)
    module = await generate(
        source.replace("entry_categories", "links").replace("cat_key", "category_ref"),
    )
    await migrate(config, migrations)
    await Tortoise.init(config=config)
    entry = await module.Entry.get(id=entry.id)
    category = await module.Category.get(id=category.id)
    assert [row.id for row in await entry.categories.all()] == [category.id]
    await entry.categories.remove(category)
    assert not await entry.categories.all()
    await entry.categories.add(category)
    await Tortoise.close_connections()
    await assert_stable(config, migrations)
    await migrate(config, migrations, target="0001")
    await Tortoise.init(config=config)
    conn = Tortoise.get_connection("default")
    _, rows = await conn.execute_query(
        "SELECT entry_key, cat_key FROM entry_categories",
    )
    assert rows[0]["entry_key"] == entry.id
    assert rows[0]["cat_key"] == category.id
    await Tortoise.close_connections()


async def test_legacy_replay_and_forward_generation_repair(project):
    """Preserve legacy DDL while repairing generated IDs with a forward migration."""
    config, migrations, generate = project
    migrations.mkdir()
    (migrations / "0001_initial.py").write_text("""
from tortoisemarch.base import BaseMigration
from tortoisemarch.operations import CreateModel
class Migration(BaseMigration):
    operations = [CreateModel(name="Entry", db_table="entry", fields=[
        ("id", "IntField", {"primary_key": True}),
        ("amount", "IntField", {"default": 7}),
    ])]
""")
    source = """
        from tortoise import fields, models
        class Entry(models.Model):
            id = fields.BigIntField(primary_key=True)
            amount = fields.IntField(default=7)
    """
    # Old DDL remains exactly as published. Apply it, insert a manual key, then
    # generate an explicit forward repair without modifying the applied file.
    original = (migrations / "0001_initial.py").read_bytes()
    (Path(migrations.parent) / "models.py").write_text(textwrap.dedent(source))
    assert (
        '"id" INTEGER PRIMARY KEY, "amount" INTEGER NOT NULL DEFAULT 7'
        in await migrate(config, migrations, sql=True)
    )
    await migrate(config, migrations)
    await Tortoise.init(config=config)
    conn = Tortoise.get_connection("default")
    await conn.execute_script("INSERT INTO entry (id) VALUES (500);")
    await Tortoise.close_connections()
    module = await generate(source)
    sql = await migrate(config, migrations, sql=True)
    assert "ADD GENERATED BY DEFAULT AS IDENTITY" in sql
    assert "DROP DEFAULT" not in sql
    await migrate(config, migrations)
    assert (migrations / "0001_initial.py").read_bytes() == original
    await Tortoise.init(config=config)
    assert (await module.Entry.create()).id == 501  # noqa: PLR2004
    assert (await module.Entry.get(id=500)).amount == 7  # noqa: PLR2004
    await Tortoise.close_connections()
    await assert_stable(config, migrations)


async def test_historical_timestamp_and_many_to_many_models(project):
    """Exercise historical defaults, timestamps and relations in a data migration."""
    config, migrations, generate = project
    source = """
        from tortoise import fields, models
        from tortoise.fields.db_defaults import Now
        class Tag(models.Model):
            name = fields.CharField(max_length=32)
        class Entry(models.Model):
            label = fields.CharField(max_length=32)
            payload = fields.JSONField(default=list)
            created = fields.DatetimeField(auto_now_add=True)
            updated = fields.DatetimeField(auto_now=True)
            db_time = fields.DatetimeField(db_default=Now())
            tags = fields.ManyToManyField("models.Tag", related_name="entries")
    """
    await generate(source)
    (migrations / "0002_data.py").write_text("""
from tortoisemarch.base import BaseMigration
from tortoisemarch.operations import RunPython
from datetime import datetime, timezone

async def forwards(apps):
    Entry = apps.get_model("Entry")
    Tag = apps.get_model("Tag")
    entry = await Entry.create(label="initial")
    assert entry.created and entry.updated and entry.db_time
    assert entry.payload == []
    old_created = entry.created
    entry.updated = datetime(2000, 1, 1, tzinfo=timezone.utc)
    entry.label = "updated"
    await entry.save()
    assert entry.created == old_created and entry.updated.year != 2000
    tag = await Tag.create(name="tag")
    await entry.tags.add(tag)
    assert (await entry.tags.all())[0].id == tag.id

class Migration(BaseMigration):
    operations = [RunPython(forwards)]
""")
    # The current model no longer manages timestamps. The data migration must
    # still use the flags and database default stored in the earlier migration.
    module = await generate(
        source.replace("auto_now_add=True", "").replace("auto_now=True", ""),
    )
    await migrate(config, migrations)
    await Tortoise.init(config=config)
    entry = await module.Entry.get(label="updated")
    assert entry.created
    assert entry.updated
    assert entry.db_time
    assert (await entry.tags.all())[0].name == "tag"
    await Tortoise.close_connections()
    await assert_stable(config, migrations)


async def test_explicit_through_and_add_remove_association(project):
    """Keep explicit through tables and reject reversal of destructive drops."""
    config, migrations, generate = project
    source = """
        from tortoise import fields, models
        class Category(models.Model):
            name = fields.CharField(max_length=32)
        class Entry(models.Model):
            name = fields.CharField(max_length=32)
            categories = fields.ManyToManyField(
                "models.Category", through="membership", related_name="entries",
            )
        class Membership(models.Model):
            entry = fields.ForeignKeyField("models.Entry", related_name="memberships")
            category = fields.ForeignKeyField(
                "models.Category", related_name="memberships",
            )
            note = fields.CharField(max_length=32, db_default="")
    """
    module = await generate(source)
    sql = await migrate(config, migrations, sql=True)
    assert sql.count('CREATE TABLE "membership"') == 1
    assert '"note" VARCHAR(32)' in sql
    await migrate(config, migrations)
    await Tortoise.init(config=config)
    entry = await module.Entry.create(name="entry")
    category = await module.Category.create(name="category")
    await entry.categories.add(category)
    assert await module.Membership.all().count() == 1
    await Tortoise.close_connections()
    await assert_stable(config, migrations)
    expanded = source.replace(
        "        class Membership",
        "            other = fields.ManyToManyField(\n"
        '                "models.Category", related_name="other_entries", '
        'through="other_link",\n            )\n        class Membership',
    )
    await generate(expanded)
    await migrate(config, migrations)
    await assert_stable(config, migrations)
    await generate(source)
    assert 'DROP TABLE IF EXISTS "other_link"' in await migrate(
        config,
        migrations,
        sql=True,
    )
    await migrate(config, migrations)
    await assert_stable(config, migrations)
    await Tortoise.init(config=config)
    assert await module.Membership.all().count() == 1
    await Tortoise.close_connections()
    with pytest.raises(NotReversibleMigrationError, match="discards association data"):
        await migrate(config, migrations, target="0002")


async def test_generation_toggle_and_rollback(project):
    """Toggle integer generation on an existing PK and undo the change."""
    config, migrations, generate = project
    source = """
        from tortoise import fields, models
        class Counter(models.Model):
            id = fields.IntField(primary_key=True, generated=False)
            value = fields.IntField(default=1)
    """
    module = await generate(source)
    await migrate(config, migrations)
    await Tortoise.init(config=config)
    manual_id = 80
    await module.Counter.create(id=manual_id)
    await Tortoise.close_connections()
    module = await generate(source.replace("generated=False", "generated=True"))
    await migrate(config, migrations)
    await Tortoise.init(config=config)
    assert (await module.Counter.create()).id == manual_id + 1
    await Tortoise.close_connections()
    await assert_stable(config, migrations)
    await migrate(config, migrations, target="0001")
    await Tortoise.init(config=config)
    conn = Tortoise.get_connection("default")
    _, rows = await conn.execute_query(
        "SELECT is_identity FROM information_schema.columns "
        "WHERE table_name='counter' AND column_name='id'",
    )
    assert rows[0]["is_identity"] == "NO"
    assert await module.Counter.all().count() == 2  # noqa: PLR2004
    await Tortoise.close_connections()


async def test_cross_app_many_to_many(tmp_path, monkeypatch):
    """Exercise a many-to-many relation across registered Tortoise apps."""
    monkeypatch.syspath_prepend(str(tmp_path))
    EXECUTOR_CACHE.clear()
    (tmp_path / "fidelity_catalog_models.py").write_text("""
from tortoise import fields, models
class CatalogTag(models.Model):
    id = fields.UUIDField(primary_key=True)
""")
    (tmp_path / "fidelity_article_models.py").write_text("""
from tortoise import fields, models
class Article(models.Model):
    name = fields.CharField(max_length=32)
    tags = fields.ManyToManyField("catalog.CatalogTag", related_name="articles")
""")
    config = {
        "connections": {"default": DATABASE_URL},
        "apps": {
            "catalog": {
                "models": ["fidelity_catalog_models"],
                "default_connection": "default",
            },
            "article": {
                "models": ["fidelity_article_models"],
                "default_connection": "default",
            },
        },
    }
    migrations = tmp_path / "migrations"
    await makemigrations(tortoise_conf=config, location=migrations)
    assert len(load_migration_state(migrations).many_to_many) == 1
    await migrate(config, migrations)
    await Tortoise.init(config=config)
    article_model = Tortoise.apps["article"]["Article"]
    tag_model = Tortoise.apps["catalog"]["CatalogTag"]
    article = await article_model.create(name="example")
    tag = await tag_model.create()
    await article.tags.add(tag)
    assert (await article.tags.all())[0].id == tag.id
    await Tortoise.close_connections()
    await assert_stable(config, migrations)
    sys.modules.pop("fidelity_catalog_models", None)
    sys.modules.pop("fidelity_article_models", None)


async def test_adopt_existing_through_table(project):
    """Record an existing join table without recreating or removing its rows."""
    config, migrations, generate = project
    source = """
        from tortoise import fields, models
        class Tag(models.Model):
            name = fields.CharField(max_length=32)
        class Post(models.Model):
            name = fields.CharField(max_length=32)
    """
    await generate(source)
    (migrations / "0002_manual_through.py").write_text("""
from tortoisemarch.base import BaseMigration
from tortoisemarch.operations import RunPython
async def forwards(conn, editor):
    await conn.execute_script(
        "CREATE TABLE post_tag ("
        "post_id INTEGER NOT NULL REFERENCES post(id) ON DELETE CASCADE, "
        "tag_id INTEGER NOT NULL REFERENCES tag(id) ON DELETE CASCADE); "
        "CREATE UNIQUE INDEX post_tag_post_id_tag_id_uniq "
        "ON post_tag(post_id, tag_id);"
    )
class Migration(BaseMigration):
    operations = [RunPython(forwards)]
""")
    await migrate(config, migrations)
    module = await generate(
        source.rstrip() + "\n            tags = fields.ManyToManyField(\n"
        '                "models.Tag", related_name="posts",\n            )\n',
    )
    adoption = next(migrations.glob("0003_*.py"))
    adoption.write_text(
        adoption.read_text().replace("adopt_existing=False", "adopt_existing=True"),
    )
    await migrate(config, migrations)
    await Tortoise.init(config=config)
    post = await module.Post.create(name="post")
    tag = await module.Tag.create(name="tag")
    await post.tags.add(tag)
    assert (await post.tags.all())[0].id == tag.id
    await Tortoise.close_connections()
    await assert_stable(config, migrations)
    await migrate(config, migrations, target="0002")
    await Tortoise.init(config=config)
    conn = Tortoise.get_connection("default")
    _, rows = await conn.execute_query("SELECT post_id, tag_id FROM post_tag")
    assert rows[0]["post_id"] == post.id
    assert rows[0]["tag_id"] == tag.id
    await Tortoise.close_connections()


async def test_table_rename_keeps_rows_and_derived_names(project):
    """Changing only Meta.table must carry every derived name through replay."""
    config, migrations, generate = project
    source = """
        from tortoise import fields, models

        class Account(models.Model):
            slug = fields.CharField(max_length=32, unique=True)
            rank = fields.IntField(db_index=True)
            class Meta:
                table = "account"
                indexes = (("slug", "rank"),)

        class Payment(models.Model):
            account = fields.ForeignKeyField("models.Account")
    """
    module = await generate(source)
    await migrate(config, migrations)
    await Tortoise.init(config=config)
    owner = await module.Account.create(slug="alice", rank=1)
    await module.Payment.create(account=owner)
    await Tortoise.close_connections()

    module = await generate(source.replace('table = "account"', 'table = "client"'))
    await migrate(config, migrations)
    await assert_stable(config, migrations)
    await Tortoise.init(config=config)
    assert (
        await module.Payment.get().select_related("account")
    ).account.slug == "alice"
    conn = Tortoise.get_connection("default")
    rows = await conn.execute_query_dict(
        "SELECT indexname FROM pg_indexes WHERE tablename = 'client'",
    )
    assert {"client_slug_uniq", "client_rank_idx", "client_slug_rank_idx"} <= {
        row["indexname"] for row in rows
    }
    await Tortoise.close_connections()
    await migrate(config, migrations, target="0001")
    await Tortoise.init(config=config)
    rows = await Tortoise.get_connection("default").execute_query_dict(
        "SELECT slug FROM account JOIN payment ON account.id = payment.account_id",
    )
    assert rows == [{"slug": "alice"}]


async def test_indexed_field_rename_then_remove_index(project, monkeypatch):
    """Later drops must address the new index name, including after rollback."""
    config, migrations, generate = project
    source = """
        from tortoise import fields, models
        class Book(models.Model):
            title = fields.CharField(max_length=64, db_index=True)
    """
    await generate(source)
    await migrate(config, migrations)
    monkeypatch.setattr("builtins.input", lambda _: "y")
    renamed = source.replace("title", "subtitle")
    await generate(renamed)
    await migrate(config, migrations)
    await assert_stable(config, migrations)
    await generate(renamed.replace("db_index=True", "db_index=False"))
    await migrate(config, migrations)
    await assert_stable(config, migrations)

    for target, expected in (
        (None, []),
        ("0002", ["book_subtitle_idx"]),
        ("0001", ["book_title_idx"]),
    ):
        if target:
            await migrate(config, migrations, target=target)
        await Tortoise.init(config=config)
        rows = await Tortoise.get_connection("default").execute_query_dict(
            "SELECT indexname FROM pg_indexes WHERE tablename='book' "
            "AND indexname LIKE '%_idx'",
        )
        assert [row["indexname"] for row in rows] == expected
        await Tortoise.close_connections()


async def test_replace_named_objects_and_remove_parent(project):
    """Free reused names and detach surviving foreign keys before dropping tables."""
    config, migrations, generate = project
    source = """
        from tortoise import fields, models
        from tortoise.migrations.constraints import CheckConstraint
        from tortoise.indexes import Index
        class Parent(models.Model):
            label = fields.TextField()
        class Child(models.Model):
            parent = fields.ForeignKeyField("models.Parent", null=True)
            sales = fields.IntField()
            cost = fields.IntField()
            class Meta:
                indexes = [Index(fields=["sales"], name="lookup")]
                constraints = [CheckConstraint(check="cost > 0", name="positive")]
    """
    await generate(source)
    await migrate(config, migrations)
    await generate(
        source.replace('fields=["sales"]', 'fields=["cost"]')
        .replace("cost > 0", "sales > 0")
        .replace(
            "class Parent(models.Model):\n            label = fields.TextField()",
            "",
        )
        .replace('parent = fields.ForeignKeyField("models.Parent", null=True)', ""),
    )
    await migrate(config, migrations)
    await assert_stable(config, migrations)
    await Tortoise.init(config=config)
    conn = Tortoise.get_connection("default")
    rows = await conn.execute_query_dict(
        "SELECT pg_get_indexdef('lookup'::regclass) AS idx, "
        "pg_get_constraintdef(oid) AS rule, to_regclass('parent') AS parent "
        "FROM pg_constraint WHERE conname = 'positive' AND conrelid='child'::regclass",
    )
    assert "(cost)" in rows[0]["idx"]
    assert "sales > 0" in rows[0]["rule"]
    assert rows[0]["parent"] is None


async def test_multiline_defaults_are_executed_as_one_script(project):
    """Newlines in SQL literals must survive both CREATE TABLE and ADD COLUMN."""
    config, migrations, generate = project
    source = """
        from tortoise import fields, models
        class Note(models.Model):
            body = fields.TextField(db_default="first\\nsecond's")
    """
    module = await generate(source)
    await migrate(config, migrations)
    await Tortoise.init(config=config)
    note = await module.Note.create()
    await Tortoise.close_connections()
    module = await generate(
        source.rstrip()
        + '\n            tag = fields.CharField(max_length=32, default="a\\nb")\n',
    )
    await migrate(config, migrations)
    await Tortoise.init(config=config)
    stored = await module.Note.get(id=note.id)
    assert stored.body == "first\nsecond's"
    assert stored.tag == "a\nb"
    await Tortoise.close_connections()
    await assert_stable(config, migrations)


async def test_unique_column_rename_retains_dependent_foreign_key(project):
    """Renaming the unique constraint in place avoids dropping a referenced key."""
    config, migrations, generate = project
    source = """
        from tortoise import fields, models
        class Author(models.Model):
            code = fields.CharField(max_length=20, unique=True, source_field="alias")
        class Book(models.Model):
            author = fields.ForeignKeyField("models.Author", to_field="code")
    """
    module = await generate(source)
    await migrate(config, migrations)
    await Tortoise.init(config=config)
    author = await module.Author.create(code="test")
    await module.Book.create(author=author)
    await Tortoise.close_connections()

    module = await generate(source.replace('"alias"', '"author_code"'))
    sql = await migrate(config, migrations, sql=True)
    assert 'RENAME CONSTRAINT "author_alias_uniq" TO "author_author_code_uniq"' in sql
    await migrate(config, migrations)
    await assert_stable(config, migrations)
    await Tortoise.init(config=config)
    assert (await module.Book.get().select_related("author")).author.code == "test"
    await Tortoise.close_connections()
    await migrate(config, migrations, target="0001")


async def _foreign_keys(table):
    """Match each single-column FK to its true physical column."""
    return {
        row["attname"]: (row["conname"], row["action"])
        for row in await Tortoise.get_connection("default").execute_query_dict(
            "SELECT a.attname, c.conname, c.confdeltype::text AS action "
            "FROM pg_constraint c JOIN pg_attribute a ON a.attrelid=c.conrelid "
            "AND c.conkey=ARRAY[a.attnum] "
            "WHERE c.conrelid=$1::regclass AND c.contype='f'",
            [table],
        )
    }


def _write_legacy_fks(migrations, keys):
    """Create an old-format file that asks PostgreSQL to assign FK names."""
    migrations.mkdir()
    initial = migrations / "0001_initial.py"
    initial.write_text(f"""
from tortoisemarch.base import BaseMigration
from tortoisemarch.operations import CreateModel
pk = ("id", "IntField", {{"primary_key": True}})
relation = {{
    "to_field": "id", "related_table": "parent", "related_model": "models.Parent",
    "on_delete": "CASCADE", "referenced_type": "IntField",
}}
class Migration(BaseMigration):
    operations = [
        CreateModel("Parent", "parent", [pk]),
        CreateModel("Child", "child_with_two_relations", [
            pk,
            ("left_parent", "ForeignKeyFieldInstance",
             dict(relation, db_column={keys["first"]!r})),
            ("right_parent", "ForeignKeyFieldInstance",
             dict(relation, db_column={keys["second"]!r})),
        ]),
    ]
""")


@pytest.mark.parametrize("legacy", [False, True])
@pytest.mark.parametrize("disable", ["first", "second"])
async def test_long_foreign_key_names(project, disable, legacy):
    """Changing either similar FK must preserve the other constraint and rows."""
    config, migrations, generate = project
    prefix = "reference_to_an_extremely_long_shared_column_prefix_"
    keys = {key: prefix + key for key in ("first", "second")}
    other = "second" if disable == "first" else "first"
    source = f"""
        from tortoise import fields, models
        class Parent(models.Model):
            pass
        class Child(models.Model):
            left_parent = fields.ForeignKeyField(
                "models.Parent", related_name="one", source_field="{keys['first']}",
            )
            right_parent = fields.ForeignKeyField(
                "models.Parent", related_name="two", source_field="{keys['second']}",
            )
            class Meta:
                table = "child_with_two_relations"
    """
    if legacy:
        _write_legacy_fks(migrations, keys)
    await generate(source)
    preview = await migrate(config, migrations, sql=True)
    assert ("CONSTRAINT " in preview) == (not legacy)
    await migrate(config, migrations)
    await Tortoise.init(config=config)
    await Tortoise.get_connection("default").execute_script(
        "INSERT INTO parent VALUES (9); "
        "INSERT INTO child_with_two_relations VALUES (1, 9, 9);",
    )
    table = "child_with_two_relations"
    original = await _foreign_keys(table)
    assert set(original) == set(keys.values())
    if not legacy:
        assert original == {
            col: (physical_fk_constraint_name(table, col), "c") for col in keys.values()
        }
    await Tortoise.close_connections()

    disabled = source.replace(
        f'source_field="{keys[disable]}"',
        f'source_field="{keys[disable]}", db_constraint=False',
    )
    await generate(disabled)
    forward = await migrate(config, migrations, sql=True)
    if legacy:
        assert "pg_catalog.pg_constraint" in forward
    else:
        assert f'DROP CONSTRAINT "{original[keys[disable]][0]}"' in forward
    await migrate(config, migrations)
    await assert_stable(config, migrations)
    await Tortoise.init(config=config)
    assert await _foreign_keys(table) == {keys[other]: original[keys[other]]}
    await Tortoise.close_connections()
    renamed = "renamed_child_with_two_relations"
    new_key = prefix + "other"
    changed = (
        source.replace(table, renamed)
        .replace(keys[disable], new_key)
        .replace('related_name="one"', 'related_name="one", on_delete=fields.RESTRICT')
        .replace('related_name="two"', 'related_name="two", on_delete=fields.RESTRICT')
    )
    await generate(changed)
    await migrate(config, migrations)
    await assert_stable(config, migrations)
    await Tortoise.init(config=config)
    assert await _foreign_keys(renamed) == {
        col: (physical_fk_constraint_name(renamed, col), "r")
        for col in (new_key, keys[other])
    }
    await Tortoise.close_connections()
    await migrate(config, migrations, target="0002" if legacy else "0001")
    await _assert_restored_keys(config, table, keys, original, legacy=legacy)


async def _assert_restored_keys(config, table, keys, original, *, legacy):
    """Check original enforcement, persisted rows and March-assigned names."""
    await Tortoise.init(config=config)
    restored = await _foreign_keys(table)
    assert set(restored) == set(original)
    assert all(action == "c" for _, action in restored.values())
    if not legacy:
        assert restored == original
    rows = await Tortoise.get_connection("default").execute_query_dict(
        "SELECT * FROM child_with_two_relations",
    )
    assert rows == [{"id": 1, keys["first"]: 9, keys["second"]: 9}]
    await Tortoise.close_connections()


async def test_legacy_fk_lookup_rejects_ambiguous_constraint():
    """Never guess between two single-column FKs on the same legacy column."""
    conn = await asyncpg.connect(DATABASE_URL)
    try:
        await conn.execute("""
            CREATE TABLE parent(id INTEGER PRIMARY KEY);
            CREATE TABLE child(parent_id INTEGER REFERENCES parent(id),
                               FOREIGN KEY (parent_id) REFERENCES parent(id));
        """)
        opts = {"type": "ForeignKeyFieldInstance", "related_table": "parent"}
        editor = PostgresSchemaEditor()
        with pytest.raises(asyncpg.TooManyRowsError):
            async with conn.transaction():
                await editor.alter_field(
                    conn,
                    "child",
                    "parent",
                    opts,
                    {**opts, "db_constraint": False},
                    explicit=True,
                )
        constraints = await conn.fetch(
            "SELECT conname FROM pg_constraint WHERE conrelid='child'::regclass "
            "AND contype='f'",
        )
        assert len(constraints) == 2  # noqa: PLR2004
    finally:
        await conn.close()


@pytest.mark.parametrize(("flag", "suffix"), [("index", "idx"), ("unique", "uniq")])
async def test_legacy_default_rename_then_remove(project, monkeypatch, flag, suffix):
    """Legacy SQL defaults and dependent objects survive a generated rename."""
    config, migrations, generate = project
    migrations.mkdir()
    initial = migrations / "0001_initial.py"
    initial.write_text(f"""
from tortoisemarch.base import BaseMigration
from tortoisemarch.operations import CreateModel
class Migration(BaseMigration):
    operations = [CreateModel("Book", "book", [
        ("id", "IntField", {{"primary_key": True}}),
        ("title", "CharField",
         {{"max_length": 64, "default": "draft", "{flag}": True}}),
    ])]
""")
    original = initial.read_bytes()
    option = "db_index" if flag == "index" else "unique"
    source = f"""
        from tortoise import fields, models
        class Book(models.Model):
            subtitle = fields.CharField(max_length=64, default="draft", {option}=True)
    """
    monkeypatch.setattr("builtins.input", lambda _: "yes")
    await generate(source)
    await migrate(config, migrations, target="0001")
    await Tortoise.init(config=config)
    await Tortoise.get_connection("default").execute_script(
        "INSERT INTO book (id) VALUES (10)",
    )
    await Tortoise.close_connections()
    await migrate(config, migrations)
    await assert_stable(config, migrations)
    await generate(source.replace(f"{option}=True", f"{option}=False"))
    await migrate(config, migrations)
    await assert_stable(config, migrations)
    for target, expected in (
        (None, []),
        ("0002", [f"book_subtitle_{suffix}"]),
        ("0001", [f"book_title_{suffix}"]),
    ):
        if target:
            await migrate(config, migrations, target=target)
        await Tortoise.init(config=config)
        conn = Tortoise.get_connection("default")
        indexes = await conn.execute_query_dict(
            "SELECT indexname FROM pg_indexes WHERE tablename='book' "
            "AND indexname <> 'book_pkey'",
        )
        assert [row["indexname"] for row in indexes] == expected
        rows = await conn.execute_query_dict("SELECT * FROM book")
        assert list(rows[0].values()) == [10, "draft"]
        defaults = await conn.execute_query_dict(
            "SELECT column_default FROM information_schema.columns "
            "WHERE table_name='book' AND column_name <> 'id'",
        )
        assert "draft" in defaults[0]["column_default"]
        await Tortoise.close_connections()
    assert initial.read_bytes() == original


@pytest.mark.parametrize(
    ("before", "after"),
    [("retired", "added"), ("retired", "alpha"), ("zulu", "added"), ("zulu", "alpha")],
)
async def test_transfer_named_index_across_models(project, before, after):
    """A PostgreSQL index name belongs to one schema, not one table."""
    config, migrations, generate = project

    def models(owner):
        index = 'class Meta: indexes = [Index(fields=["value"], name="lookup")]'
        return f"""
        from tortoise import fields, models
        from tortoise.indexes import Index
        class Alpha(models.Model):
            value = fields.IntField()
            {index if owner == "alpha" else ""}
        class Zulu(models.Model):
            value = fields.IntField()
            {index if owner == "zulu" else ""}
        """ + (
            f"""
        class Retired(models.Model):
            value = fields.IntField()
            remaining = fields.BooleanField()
            other = fields.TextField()
            {index}
        """
            if owner == "retired"
            else (
                f"""
        class Added(models.Model):
            value = fields.CharField(max_length=16)
            {index}
        """
                if owner == "added"
                else ""
            )
        )

    await generate(models(before))
    await migrate(config, migrations)
    await generate(models(after))
    await migrate(config, migrations)
    await assert_stable(config, migrations)
    for target, expected in [(None, after), ("0001", before)]:
        if target and before == "retired":
            break
        if target:
            await migrate(config, migrations, target=target)
        await Tortoise.init(config=config)
        rows = await Tortoise.get_connection("default").execute_query_dict(
            "SELECT tablename FROM pg_indexes WHERE indexname='lookup'",
        )
        assert rows == [{"tablename": expected}]
        await Tortoise.close_connections()


@pytest.mark.parametrize(("flag", "suffix"), [("db_index", "idx"), ("unique", "uniq")])
@pytest.mark.parametrize("rename", [False, True])
async def test_transfer_implicit_index_across_models(project, flag, suffix, rename):
    """Both a.b_c and a_b.c derive the same physical index name."""
    config, migrations, generate = project

    def models(*, transfer):
        left = "prior" if rename and not transfer else "b_c"
        right = "later" if rename and transfer else "c"
        return f"""
        from tortoise import fields, models
        class A(models.Model):
            b_c = fields.IntField(source_field="{left}", {flag}={rename or transfer})
        class AB(models.Model):
            c = fields.IntField(source_field="{right}", {flag}={rename or not transfer})
            class Meta:
                table = "a_b"
        """

    await generate(models(transfer=False))
    await migrate(config, migrations)
    await generate(models(transfer=True))
    await assert_stable(config, migrations)
    conn = await asyncpg.connect(DATABASE_URL)
    try:
        await conn.execute("INSERT INTO a VALUES (1, 7); INSERT INTO a_b VALUES (2, 9)")
        name = f"a_b_c_{suffix}"
        for target, owner in [(None, "a"), ("0001", "a_b")]:
            sql = await migrate(config, migrations, target=target, sql=True)
            assert name in sql
            await migrate(config, migrations, target=target)
            assert (
                await conn.fetchval(
                    "SELECT tablename FROM pg_indexes WHERE indexname=$1",
                    name,
                )
                == owner
            )
            assert tuple(await conn.fetchrow("SELECT * FROM a")) == (1, 7)
            assert tuple(await conn.fetchrow("SELECT * FROM a_b")) == (2, 9)
    finally:
        await conn.close()


def _mixed_constraints(unique, check):
    """Build two differently typed constraints on one table."""
    return f"""
        from tortoise import fields, models
        from tortoise.migrations.constraints import CheckConstraint, UniqueConstraint
        class Item(models.Model):
            value = fields.IntField()
            class Meta:
                constraints = [
                    UniqueConstraint(fields=("value",), name="{unique}"),
                    CheckConstraint(check="value > 0", name="{check}"),
                ]
    """


async def test_mixed_constraint_swap(project):
    """A CHECK and UNIQUE cannot trade names directly on the same table."""
    config, migrations, generate = project
    await generate(_mixed_constraints("one", "two"))
    await migrate(config, migrations)
    with pytest.raises(InvalidMigrationError, match="temporary name"):
        await generate(_mixed_constraints("two", "one"))
    assert not list(migrations.glob("0002_*.py"))


async def test_mixed_constraint_rename_chain(project):
    """A UNIQUE must vacate its table-local name before a CHECK can take it."""
    config, migrations, generate = project
    await generate(_mixed_constraints("one", "two"))
    await migrate(config, migrations)
    await generate(_mixed_constraints("three", "one"))
    await assert_stable(config, migrations)
    conn = await asyncpg.connect(DATABASE_URL)
    try:
        for target, unique, check in [(None, "three", "one"), ("0001", "one", "two")]:
            await migrate(config, migrations, target=target)
            rows = await conn.fetch(
                "SELECT contype::text, conname FROM pg_constraint "
                "WHERE conrelid='item'::regclass AND contype IN ('u', 'c')",
            )
            assert dict(rows) == {"u": unique, "c": check}
    finally:
        await conn.close()
