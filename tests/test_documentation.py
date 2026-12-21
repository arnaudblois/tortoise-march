"""Run the published examples against a clean database to catch API drift."""

import re
import sys
from pathlib import Path

import asyncpg
import pytest

from tests.conftest import DATABASE_URL
from tortoisemarch.makemigrations import makemigrations
from tortoisemarch.migrate import migrate, show_migration_sql

pytestmark = pytest.mark.postgres
ROOT = Path(__file__).resolve().parents[1]


def _examples(file: str, language: str) -> list[str]:
    """Collect fenced examples from a guide in reading order."""
    source = (ROOT / file).read_text(encoding="utf-8")
    return re.findall(rf"^```{language}\n(.*?)^```$", source, re.MULTILINE | re.DOTALL)


async def test_quick_start_and_data_migration(tmp_path, monkeypatch):
    """The quick start should work with a pre-existing book and a fresh checkout."""
    model, settings, backfill = _examples("README.md", "python")
    (config,) = _examples("README.md", "toml")
    monkeypatch.chdir(tmp_path)
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.setenv("DATABASE_URL", DATABASE_URL)
    for option in ("LOCATION", "SRC_FOLDER", "TORTOISE_ORM"):
        monkeypatch.delenv(f"TORTOISEMARCH_{option}", raising=False)

    package = tmp_path / "myproj"
    package.mkdir()
    (package / "__init__.py").touch()
    (package / "settings.py").write_text(settings)
    (tmp_path / "pyproject.toml").write_text(config)
    models = package / "models.py"
    models.write_text(model)

    conn = await asyncpg.connect(DATABASE_URL)
    try:
        await makemigrations()
        assert await show_migration_sql("0001") == await migrate(sql=True)
        await migrate()
        await makemigrations(check_only=True)
        await conn.execute("INSERT INTO book (title) VALUES ('Test')")

        nullable = model + "    slug = fields.CharField(max_length=64, null=True)\n"
        models.write_text(nullable)
        sys.modules.pop("myproj.models")
        await makemigrations(name="add_slug")
        await makemigrations(empty=True, name="fill_slugs")
        (tmp_path / "migrations" / "0003_fill_slugs.py").write_text(backfill)
        await migrate()
        assert await conn.fetchval("SELECT slug FROM book") == "book-1"

        models.write_text(nullable.replace(", null=True", ""))
        sys.modules.pop("myproj.models")
        monkeypatch.setattr("builtins.input", lambda _: "yes")
        await makemigrations()
        await migrate()
        await makemigrations(check_only=True)
        assert await conn.fetchval(
            "SELECT attnotnull FROM pg_attribute "
            "WHERE attrelid='book'::regclass AND attname='slug'",
        )
    finally:
        await conn.close()
        for module in ("myproj.models", "myproj.settings", "myproj"):
            sys.modules.pop(module, None)


async def test_postgresql_guide_constraints(tmp_path, monkeypatch):
    """Compile and apply the actual model declarations from the PostgreSQL guide."""
    monkeypatch.syspath_prepend(str(tmp_path))
    source = "\n".join(_examples("docs/postgresql.md", "python"))
    (tmp_path / "models.py").write_text(source)
    config = {
        "connections": {"default": DATABASE_URL},
        "apps": {"models": {"models": ["models"], "default_connection": "default"}},
    }
    migrations = tmp_path / "migrations"
    await makemigrations(config, migrations)
    sql = await migrate(config, migrations, sql=True)
    assert 'CONSTRAINT "member_age" CHECK' in sql
    assert 'CONSTRAINT "member_tenant_email" UNIQUE' in sql
    assert 'CONSTRAINT "booking_no_overlap" EXCLUDE' in sql
    await migrate(config, migrations)
    await makemigrations(config, migrations, check_only=True)
