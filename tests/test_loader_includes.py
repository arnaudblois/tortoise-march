"""Tests for loading migrations with included directories."""

import os
import py_compile
from pathlib import Path
from textwrap import dedent

import pytest

from tortoisemarch.exceptions import InvalidMigrationError
from tortoisemarch.loader import load_migration_state


def _write_migration(path: Path, model_name: str, table: str) -> None:
    """Write a minimal migration module for a single CreateModel operation."""
    content = dedent(
        f"""
        from tortoisemarch.base import BaseMigration
        from tortoisemarch.operations import CreateModel

        class Migration(BaseMigration):
            operations = [
                CreateModel(
                    name={model_name!r},
                    db_table={table!r},
                    fields=[("id", "IntField", {{"primary_key": True}})],
                ),
            ]
        """,
    ).lstrip()
    path.write_text(content, encoding="utf-8")


def test_load_migration_state_with_includes(tmp_path: Path) -> None:
    """Load state from included and main migration directories."""
    include_dir = tmp_path / "lib_migrations"
    include_dir.mkdir()
    _write_migration(include_dir / "0001_create_foo.py", "Foo", "foo")

    main_dir = tmp_path / "migrations"
    main_dir.mkdir()
    _write_migration(main_dir / "0001_create_bar.py", "Bar", "bar")

    state = load_migration_state(
        migration_dir=main_dir,
        include_dirs=[("lib", include_dir)],
    )

    assert "Foo" in state.model_states
    assert "Bar" in state.model_states


def test_load_migration_state_rejects_duplicate_numbers_in_main_dir(
    tmp_path: Path,
) -> None:
    """We reject duplicate numeric prefixes during migration replay."""
    migrations_dir = tmp_path / "migrations"
    migrations_dir.mkdir()
    _write_migration(migrations_dir / "0001_create_foo.py", "Foo", "foo")
    _write_migration(migrations_dir / "0001_create_bar.py", "Bar", "bar")

    with pytest.raises(InvalidMigrationError, match="Conflicting migration numbers"):
        load_migration_state(migration_dir=migrations_dir)


def test_load_migration_state_rejects_duplicate_numbers_in_include_dir(
    tmp_path: Path,
) -> None:
    """We validate included migration directories with the same rules."""
    include_dir = tmp_path / "lib_migrations"
    include_dir.mkdir()
    _write_migration(include_dir / "0001_create_foo.py", "Foo", "foo")
    _write_migration(include_dir / "0001_create_bar.py", "Bar", "bar")

    main_dir = tmp_path / "migrations"
    main_dir.mkdir()
    _write_migration(main_dir / "0001_create_baz.py", "Baz", "baz")

    with pytest.raises(InvalidMigrationError, match="Conflicting migration numbers"):
        load_migration_state(
            migration_dir=main_dir,
            include_dirs=[("lib", include_dir)],
        )


def test_replay_reads_source_despite_matching_bytecode_timestamp(tmp_path):
    """Even a same-size edit within one second must invalidate the old migration."""
    path = tmp_path / "0001_create.py"
    _write_migration(path, "Foo", "foo")
    timestamp = path.stat().st_mtime
    py_compile.compile(
        str(path),
        invalidation_mode=py_compile.PycInvalidationMode.TIMESTAMP,
    )
    _write_migration(path, "Bar", "bar")
    os.utime(path, (timestamp, timestamp))
    assert list(load_migration_state(tmp_path).model_states) == ["Bar"]
