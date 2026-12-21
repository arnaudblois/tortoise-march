"""Test suite for the state extraction from the model code."""

import sys
import textwrap

from tortoise import Tortoise, fields
from tortoise.contrib.test import tortoise_test_context
from tortoise.fields.db_defaults import Now
from tortoise.models import Model

from tortoisemarch.constraints import FieldRef, RawSQL
from tortoisemarch.extensions import PostgresExtension
from tortoisemarch.extractor import extract_field_state, extract_project_state
from tortoisemarch.model_state import (
    ConstraintState,
    FieldState,
    IndexState,
    ProjectState,
)
from tortoisemarch.schema_filtering import compact_opts_for_code


class PrimaryKeyField(fields.UUIDField):
    """Shorthand field for primary key.

    This also tests that inherited FK fields are correctly handled.
    """

    def __init__(self, **kwargs):
        """Set primary_key attribute to True by default."""
        kwargs.setdefault("primary_key", True)
        super().__init__(**kwargs)


class Author(Model):
    """Test model of an Author."""

    id = fields.IntField(primary_key=True)
    name = fields.CharField(max_length=100)
    active = fields.BooleanField(default=True)

    class Meta:
        table = "author"


class Book(Model):
    """Test model for a Book."""

    id = PrimaryKeyField()
    title = fields.CharField(max_length=200)
    author = fields.ForeignKeyField("models.Author", related_name="books")

    class Meta:
        table = "book"


async def test_extract_project_state_with_fk():
    """Test the extraction of the code into a ProjectState."""
    async with tortoise_test_context([__name__]):
        state = extract_project_state(apps=Tortoise.apps)
        assert isinstance(state, ProjectState)
        assert set(state.model_states.keys()) == {"Author", "Book"}

        author_model = state.get_model("Author")
        book_model = state.get_model("Book")

        assert author_model.db_table == "author"
        assert book_model.db_table == "book"

        author_fields = dict(author_model.field_states)
        book_fields = dict(book_model.field_states)

        # Author fields
        assert author_fields["id"].field_type == "IntField"
        assert author_fields["name"].field_type == "CharField"
        assert author_fields["active"].field_type == "BooleanField"
        assert author_fields["active"].default is True
        # Book fields
        # We only keep the logical FK field 'author', the backing column is in db_column
        assert set(book_fields.keys()) == {"id", "title", "author"}

        assert book_fields["id"].field_type == "UUIDField"
        assert book_fields["title"].field_type == "CharField"

        fk = book_fields["author"]
        # Logical type
        assert fk.field_type == "ForeignKeyFieldInstance"
        # Backing DB column name
        assert fk.db_column == "author_id"
        # FK target type inferred from Author.id (IntField)
        assert fk.referenced_type == "IntField"
        # Nullability
        assert fk.null is False
        # Sanity: relation metadata
        assert fk.related_table == "author"
        assert fk.to_field == "id"


async def test_extract_project_state_multiple_apps(tmp_path):
    """Ensure models registered under different app labels are extracted."""
    mod_catalog = tmp_path / "catalog_models.py"
    mod_catalog.write_text(
        textwrap.dedent(
            """
            from tortoise import fields, models

            class CatalogEntry(models.Model):
                id = fields.IntField(primary_key=True)
                name = fields.CharField(max_length=50)

                class Meta:
                    table = "catalog_entry"
            """,
        ),
    )

    mod_accounts = tmp_path / "accounts_models.py"
    mod_accounts.write_text(
        textwrap.dedent(
            """
            from tortoise import fields, models

            class AccountUser(models.Model):
                id = fields.IntField(primary_key=True)
                email = fields.CharField(max_length=100)

                class Meta:
                    table = "account_user"
            """,
        ),
    )

    sys.path.insert(0, str(tmp_path))
    try:
        await Tortoise.init(
            db_url="sqlite://:memory:",
            modules={
                "catalog": ["catalog_models"],
                "accounts": ["accounts_models"],
            },
        )
        state = extract_project_state(apps=Tortoise.apps)
        assert set(state.model_states.keys()) == {"CatalogEntry", "AccountUser"}
        assert state.get_model("CatalogEntry").db_table == "catalog_entry"
        assert state.get_model("AccountUser").db_table == "account_user"
    finally:
        await Tortoise.close_connections()
        sys.path.remove(str(tmp_path))


def test_extract_model_state_respects_indexes_and_unique_together(tmp_path):
    """Test that indexes and unique_together are captured explicitly."""
    mod = tmp_path / "indexed_models.py"
    mod.write_text(
        textwrap.dedent(
            """
            from tortoise import fields, models

            class Indexed(models.Model):
                a = fields.IntField()
                b = fields.IntField()
                c = fields.IntField()

                class Meta:
                    indexes = (("a", "b"),)
                    unique_together = (("b", "c"),)
            """,
        ),
    )

    sys.path.insert(0, str(tmp_path))
    try:
        from indexed_models import Indexed  # noqa: PLC0415

        state = extract_project_state(apps={"default": {"Indexed": Indexed}})
        ms = state.get_model("Indexed")
        assert ms.indexes == [IndexState(columns=("a", "b"))]
        assert ms.constraints == [ConstraintState(kind="unique", columns=("b", "c"))]
    finally:
        sys.path.remove(str(tmp_path))


async def test_extract_one_to_one_always_sets_unique(tmp_path):
    """OneToOne extraction should persist unique=True for schema stability."""
    mod = tmp_path / "one_to_one_models.py"
    mod.write_text(
        textwrap.dedent(
            """
            from tortoise import fields, models

            class Member(models.Model):
                id = fields.IntField(primary_key=True)

                class Meta:
                    table = "member"

            class Profile(models.Model):
                id = fields.IntField(primary_key=True)
                member = fields.OneToOneField("models.Member", related_name="profile")

                class Meta:
                    table = "profile"
            """,
        ),
    )

    sys.path.insert(0, str(tmp_path))
    try:
        await Tortoise.init(
            db_url="sqlite://:memory:",
            modules={"models": ["one_to_one_models"]},
        )
        state = extract_project_state(apps=Tortoise.apps)
        profile = state.get_model("Profile")
        assert profile.field_states["member"].field_type == "OneToOneFieldInstance"
        assert profile.field_states["member"].unique is True
    finally:
        await Tortoise.close_connections()
        sys.path.remove(str(tmp_path))


def test_extract_model_state_reads_meta_constraints(tmp_path):
    """Meta.constraints should become explicit model constraint state."""
    mod = tmp_path / "constraint_models.py"
    mod.write_text(
        textwrap.dedent(
            """
            from tortoise import fields, models

            class UniqueConstraint:
                def __init__(self, *, fields, name=None):
                    self.fields = fields
                    self.name = name

                def deconstruct(self):
                    return (
                        "tortoise.constraints.UniqueConstraint",
                        [],
                        {"fields": list(self.fields), "name": self.name},
                    )

            class CheckConstraint:
                def __init__(self, *, check, name=None):
                    self.check = check
                    self.name = name

                def deconstruct(self):
                    return (
                        "tortoise.constraints.CheckConstraint",
                        [],
                        {"check": self.check, "name": self.name},
                    )

            class Constrained(models.Model):
                email = fields.CharField(max_length=255)
                age = fields.IntField()

                class Meta:
                    constraints = (
                        UniqueConstraint(
                            fields=("email",),
                            name="constrained_email_uniq",
                        ),
                        CheckConstraint(
                            check="age >= 18",
                            name="constrained_age_check",
                        ),
                    )
            """,
        ),
    )

    sys.path.insert(0, str(tmp_path))
    try:
        from constraint_models import Constrained  # noqa: PLC0415

        state = extract_project_state(apps={"default": {"Constrained": Constrained}})
        ms = state.get_model("Constrained")
        assert ms.constraints == [
            ConstraintState(
                kind="unique",
                name="constrained_email_uniq",
                columns=("email",),
            ),
            ConstraintState(
                kind="check",
                name="constrained_age_check",
                check="age >= 18",
            ),
        ]
    finally:
        sys.path.remove(str(tmp_path))


def test_extract_model_state_reads_tortoisemarch_constraints(tmp_path):
    """TortoiseMarch-only Meta constraints should become explicit state."""
    mod = tmp_path / "exclusion_models.py"
    mod.write_text(
        textwrap.dedent(
            """
            from tortoise import fields, models

            from tortoisemarch.constraints import ExclusionConstraint

            class Booking(models.Model):
                room = fields.IntField()
                timespan = fields.CharField(max_length=255)

                class Meta:
                    tortoisemarch_constraints = (
                        ExclusionConstraint(
                            expressions=(("room", "="), ("timespan", "&&")),
                            name="booking_room_timespan_excl",
                            index_type="gist",
                            condition="cancelled_at IS NULL",
                        ),
                    )
            """,
        ),
    )

    sys.path.insert(0, str(tmp_path))
    try:
        from exclusion_models import Booking  # noqa: PLC0415

        state = extract_project_state(apps={"default": {"Booking": Booking}})
        ms = state.get_model("Booking")
        assert ms.constraints == [
            ConstraintState(
                kind="exclude",
                name="booking_room_timespan_excl",
                expressions=((FieldRef("room"), "="), (FieldRef("timespan"), "&&")),
                index_type="gist",
                condition="cancelled_at IS NULL",
            ),
        ]
    finally:
        sys.path.remove(str(tmp_path))


def test_extract_project_state_dedupes_tortoisemarch_extensions(tmp_path):
    """Model-local extension declarations should become project-level requirements."""
    mod = tmp_path / "extension_models.py"
    mod.write_text(
        textwrap.dedent(
            """
            from tortoise import fields, models

            from tortoisemarch.extensions import PostgresExtension

            class Practitioner(models.Model):
                id = fields.UUIDField(primary_key=True)

                class Meta:
                    tortoisemarch_extensions = (
                        PostgresExtension("btree_gist"),
                    )

            class Booking(models.Model):
                id = fields.UUIDField(primary_key=True)
                practitioner = fields.ForeignKeyField(
                    "models.Practitioner",
                    related_name="bookings",
                )

                class Meta:
                    tortoisemarch_extensions = (
                        PostgresExtension("BTREE_GIST"),
                    )
            """,
        ),
    )

    sys.path.insert(0, str(tmp_path))
    try:
        from extension_models import Booking, Practitioner  # noqa: PLC0415

        state = extract_project_state(
            apps={"default": {"Booking": Booking, "Practitioner": Practitioner}},
        )

        assert state.extensions == [PostgresExtension("btree_gist")]
    finally:
        sys.path.remove(str(tmp_path))


def test_extract_model_state_reads_expression_nodes_in_tortoisemarch_constraints(
    tmp_path,
):
    """Typed exclusion-expression nodes should survive extraction unchanged."""
    mod = tmp_path / "expression_exclusion_models.py"
    mod.write_text(
        textwrap.dedent(
            """
            from tortoise import fields, models

            from tortoisemarch.constraints import (
                ExclusionConstraint,
                FieldRef,
                RawSQL,
            )

            class Booking(models.Model):
                practitioner = fields.ForeignKeyField(
                    "models.Practitioner",
                    related_name="bookings",
                )
                start_at = fields.DatetimeField()
                end_at = fields.DatetimeField()

                class Meta:
                    tortoisemarch_constraints = (
                        ExclusionConstraint(
                            expressions=(
                                (FieldRef("practitioner"), "="),
                                (RawSQL("tstzrange(start_at, end_at, '[)')"), "&&"),
                            ),
                            name="booking_practitioner_window_excl",
                            index_type="gist",
                            condition="cancelled_at IS NULL",
                        ),
                    )

            class Practitioner(models.Model):
                id = fields.IntField(primary_key=True)
            """,
        ),
    )

    sys.path.insert(0, str(tmp_path))
    try:
        from expression_exclusion_models import Booking, Practitioner  # noqa: PLC0415

        state = extract_project_state(
            apps={"default": {"Booking": Booking, "Practitioner": Practitioner}},
        )
        ms = state.get_model("Booking")
        assert ms.constraints == [
            ConstraintState(
                kind="exclude",
                name="booking_practitioner_window_excl",
                expressions=(
                    (FieldRef("practitioner"), "="),
                    (RawSQL("tstzrange(start_at, end_at, '[)')"), "&&"),
                ),
                index_type="gist",
                condition="cancelled_at IS NULL",
            ),
        ]
    finally:
        sys.path.remove(str(tmp_path))


def test_field_schema_metadata_survives_compaction():
    """Explicit generation and falsey defaults survive migration code generation."""

    class CustomBigInt(fields.BigIntField):
        pass

    class EncryptedText(fields.TextField):
        pass

    examples = [
        (CustomBigInt(), "BigIntField", None, {"kind": "none"}),
        (
            fields.SmallIntField(primary_key=True),
            "SmallIntField",
            True,
            {"kind": "none"},
        ),
        (
            fields.IntField(primary_key=True, generated=False),
            "IntField",
            False,
            {"kind": "none"},
        ),
        (
            fields.IntField(db_default=0),
            "IntField",
            None,
            {"kind": "literal", "value": 0},
        ),
        (
            fields.BooleanField(db_default=False),
            "BooleanField",
            None,
            {"kind": "literal", "value": False},
        ),
        (
            EncryptedText(db_default=""),
            "TextField",
            None,
            {"kind": "literal", "value": ""},
        ),
        (
            fields.DatetimeField(db_default=Now()),
            "DatetimeField",
            None,
            {"kind": "sql", "value": "CURRENT_TIMESTAMP"},
        ),
    ]
    for field, kind, generated, db_default in examples:
        state = extract_field_state("example", field)
        replayed = FieldState("example", kind, **compact_opts_for_code(state.options))
        assert state.field_type == kind
        assert replayed.generated is generated
        assert replayed.db_default == db_default
    assert extract_field_state("when", fields.TimeField(auto_now_add=True)).auto_now_add
    assert extract_field_state("when", fields.DatetimeField(auto_now=True)).auto_now
