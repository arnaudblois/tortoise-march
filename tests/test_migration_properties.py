"""Generate real model histories and check every prefix, including on rollback."""

import sys
from collections.abc import AsyncIterator
from contextlib import redirect_stdout
from copy import deepcopy
from dataclasses import dataclass
from io import StringIO
from pathlib import Path
from tempfile import TemporaryDirectory
from types import ModuleType, SimpleNamespace
from typing import NamedTuple
from unittest.mock import AsyncMock, call

import asyncpg
import pytest
from hypothesis import example, given, settings
from hypothesis import strategies as st
from tortoise import fields, models
from tortoise.migrations.constraints import UniqueConstraint

from tests.conftest import DATABASE_URL
from tortoisemarch.base import BaseMigration
from tortoisemarch.differ import diff_states
from tortoisemarch.exceptions import NotReversibleMigrationError
from tortoisemarch.extractor import extract_project_state
from tortoisemarch.loader import (
    import_module_from_path,
    iter_migration_files,
    load_migration_state,
)
from tortoisemarch.makemigrations import makemigrations
from tortoisemarch.model_state import ProjectState
from tortoisemarch.schema_editor import PostgresSchemaEditor
from tortoisemarch.writer import write_migration


@dataclass(frozen=True)
class BookSchema:
    """Small, printable inputs keep Hypothesis counterexamples easy to reproduce."""

    table: str = "book"
    title: str = "title"
    column: str | None = None
    length: int = 16
    default: str | None = None
    nullable: bool = False
    indexed: bool = False
    unique: bool = False
    compound: str | None = None
    author_column: str = "author_id"
    enforce_fk: bool = True
    cascade: bool = True
    pages: int | None = None
    through: str = "mentorship"
    mentor_key: str = "mentor_id"
    unique_pairs: bool = True
    enforce_pairs: bool = True

    def model_module(self) -> ModuleType:
        """Create fresh model classes because Tortoise binds relations in place."""

        class Author(models.Model):
            id = fields.IntField(primary_key=True, source_field="author_key")
            mentors = fields.ManyToManyField(
                "models.Author",
                related_name="students",
                through=self.through,
                backward_key="student_id",
                forward_key=self.mentor_key,
                unique=self.unique_pairs,
                db_constraint=self.enforce_pairs,
            )

        class Meta:
            table = self.table
            indexes = (("author", self.title),) if self.compound == "index" else ()
            unique_together = (
                (("author", self.title),) if self.compound == "unique" else ()
            )
            if self.compound == "named":
                constraints = (
                    UniqueConstraint(
                        fields=("author", self.title),
                        name="author_and_title",
                    ),
                )

        title = fields.CharField(
            max_length=self.length,
            null=self.nullable,
            unique=self.unique,
            db_index=self.indexed,
            source_field=self.column,
            **({"db_default": self.default} if self.default is not None else {}),
        )
        author = fields.ForeignKeyField(
            "models.Author",
            source_field=self.author_column,
            db_constraint=self.enforce_fk,
            on_delete=fields.CASCADE if self.cascade else fields.RESTRICT,
        )
        attrs = {"Meta": Meta, self.title: title, "author": author}
        if self.pages is not None:
            attrs["pages"] = fields.IntField(default=self.pages)
        module = ModuleType("library_models")
        module.Author = Author
        module.Book = type("Book", (models.Model,), attrs)
        return module


# Existing titles and defaults fit every generated length. Every edit after
# the initial schema has pages, so adding it only ever needs a reversible ADD.
edits = st.builds(
    BookSchema,
    table=st.sampled_from(["book", "volume"]),
    title=st.sampled_from(["title", "subtitle"]),
    column=st.sampled_from([None, "display_name"]),
    length=st.integers(16, 128),
    default=st.none() | st.text(alphabet="aZ9_'\\;\n雪", max_size=12),
    nullable=st.booleans(),
    indexed=st.booleans(),
    unique=st.booleans(),
    compound=st.sampled_from([None, "index", "unique", "named"]),
    author_column=st.sampled_from(["author_id", "writer_ref"]),
    enforce_fk=st.booleans(),
    cascade=st.booleans(),
    pages=st.integers(0, 1000),
    through=st.sampled_from(["mentorship", "credits"]),
    mentor_key=st.sampled_from(["mentor_id", "advisor"]),
    unique_pairs=st.booleans(),
    enforce_pairs=st.booleans(),
)
histories = st.lists(edits, min_size=1, max_size=3)


async def _generate(directory: Path, version: BookSchema) -> ProjectState:
    """Run the same generator and check-only path as the CLI for one revision."""
    module = version.model_module()
    config = {
        "connections": {"default": "sqlite://:memory:"},
        "apps": {
            "models": {"models": [module.__name__], "default_connection": "default"},
        },
    }
    # The only rename candidate is the title, and the fixture rows have no
    # nulls. Both interactive confirmations are therefore safe for these inputs.
    with pytest.MonkeyPatch.context() as patch, redirect_stdout(StringIO()):
        patch.setitem(sys.modules, module.__name__, module)
        patch.setattr("builtins.input", lambda _: "yes")
        await makemigrations(config, directory, name="revision")
        await makemigrations(config, directory, check_only=True)
    return extract_project_state(
        apps={"models": {"Author": module.Author, "Book": module.Book}},
    )


class Revision(NamedTuple):
    """Keep the original input independent of the imported migration file."""

    version: BookSchema
    target: ProjectState
    migration: type[BaseMigration]


async def _revisions(
    directory: Path,
    history: list[BookSchema],
) -> AsyncIterator[Revision]:
    count = 0
    for version in [BookSchema(), *history]:
        target = await _generate(directory, version)
        files = list(iter_migration_files(directory))
        if len(files) == count:
            # Consecutive equivalent models should not produce an empty file.
            assert diff_states(load_migration_state(directory), target) == []
            continue
        count += 1
        assert len(files) == count
        module = import_module_from_path(files[-1], "library_migration")
        yield Revision(version, target, module.Migration)


async def _assert_previews(migration):
    """Compare whole SQL scripts, as a default can contain a literal newline."""
    editor = PostgresSchemaEditor()
    conn = SimpleNamespace(execute_script=AsyncMock())
    forward = await migration.to_sql(None, editor)
    await migration.apply(conn, editor)
    assert conn.execute_script.await_args_list == [call(sql) for sql in forward]

    conn.execute_script.reset_mock()
    reverse = await migration.unapply_to_sql(None, editor)
    await migration.unapply(conn, editor)
    assert conn.execute_script.await_args_list == [call(sql) for sql in reverse]


@settings(max_examples=40, deadline=None)
@given(histories)
@example(
    [
        BookSchema(column="display_name", compound="named", pages=0),
        BookSchema(title="subtitle", column="display_name", compound="named", pages=0),
    ],
)
async def test_generated_history_replays_every_revision(history):
    """Compacted files must retain all field metadata and reach a stable diff."""
    with TemporaryDirectory() as folder:
        directory = Path(folder)
        async for revision in _revisions(directory, history):
            replayed = load_migration_state(directory)
            assert diff_states(replayed, revision.target) == []
            assert ProjectState.from_dict(replayed.to_dict()) == replayed
            await _assert_previews(revision.migration)


@pytest.mark.parametrize("edit", ["drop_table", "drop_column", "drop_links", "widen"])
@settings(max_examples=5, deadline=None)
@given(version=edits)
async def test_lossy_changes_refuse_rollback_before_executing_sql(edit, version):
    """Compaction must preserve the reason a change cannot be reversed."""
    with TemporaryDirectory() as folder, redirect_stdout(StringIO()):
        directory = Path(folder)
        await _generate(directory, version)
        before = load_migration_state(directory)
        after = deepcopy(before)
        if edit == "drop_table":
            del after.model_states["Book"]
        elif edit == "drop_column":
            del after.get_model("Book").field_states["pages"]
        elif edit == "drop_links":
            after.many_to_many.clear()
        else:
            # Values written after widening might no longer fit in an INTEGER.
            after.get_model("Book").field_states["pages"].field_type = "BigIntField"

        operations = diff_states(before, after)
        assert len(operations) == 1
        path = write_migration(operations, directory)
        migration = import_module_from_path(Path(path), "lossy_migration").Migration
        assert diff_states(load_migration_state(directory), after) == []

    editor = PostgresSchemaEditor()
    conn = SimpleNamespace(execute_script=AsyncMock())
    assert await migration.to_sql(None, editor)
    with pytest.raises(NotReversibleMigrationError):
        await migration.unapply_to_sql(None, editor)
    with pytest.raises(NotReversibleMigrationError):
        await migration.unapply(conn, editor)
    conn.execute_script.assert_not_awaited()


async def _catalog(conn):
    """Compare schema semantics, ignoring OIDs and physical column order."""
    columns = await conn.fetch(
        """
        SELECT table_name, column_name, data_type, character_maximum_length,
               is_nullable, column_default, identity_generation
        FROM information_schema.columns WHERE table_schema = current_schema()
        ORDER BY table_name, column_name
        """,
    )
    # PostgreSQL keeps the old generated primary key name on table rename.
    # March owns the other index and constraint names, so compare those too.
    constraints = await conn.fetch(
        """
        SELECT conrelid::regclass::text,
               CASE WHEN contype <> 'p' THEN conname END, pg_get_constraintdef(oid)
        FROM pg_constraint WHERE connamespace = current_schema()::regnamespace
          AND contype IN ('p', 'f', 'c', 'u', 'x')
        ORDER BY 1, 2, 3
        """,
    )
    indexes = await conn.fetch(
        """
        SELECT pg_get_indexdef(indexrelid) FROM pg_index
        JOIN pg_class ON oid = indrelid
        WHERE relnamespace = current_schema()::regnamespace AND NOT indisprimary
        ORDER BY 1
        """,
    )
    return columns, constraints, indexes


async def _fresh_catalog(conn, target):
    """Build the target from scratch, then discard it before testing ALTERs."""
    savepoint = conn.transaction()
    await savepoint.start()
    try:
        for op in diff_states(ProjectState(), target):
            await op.apply(conn, PostgresSchemaEditor())
        return await _catalog(conn)
    finally:
        await savepoint.rollback()


async def _assert_rows(conn, version, pages):
    """Read by physical column name so a misplaced rename cannot hide lost data."""
    links = await conn.fetch(
        (
            "SELECT * FROM mentorship"
            if version.through == "mentorship"
            else "SELECT * FROM credits"
        ),
    )
    assert [dict(row) for row in links] == [{"student_id": 7, version.mentor_key: 9}]
    query = (
        "SELECT * FROM book ORDER BY id"
        if version.table == "book"
        else "SELECT * FROM volume ORDER BY id"
    )
    rows = await conn.fetch(query)
    assert [dict(row) for row in rows] == [
        {
            "id": pk,
            version.column or version.title: title,
            version.author_column: 7,
            **({"pages": pages} if version.pages is not None else {}),
        }
        for pk, title in [(1, "Alice"), (2, "Bob")]
    ]


async def _round_trip(conn, directory, history):
    editor = PostgresSchemaEditor()
    # Existing rows get the first ADD COLUMN default. Subsequent changes
    # to the default must leave those values untouched, even during rollback.
    backfill = history[0].pages
    steps = []
    async for revision in _revisions(directory, history):
        catalog = await _fresh_catalog(conn, revision.target)
        steps.append((revision, catalog))

    for i, (revision, catalog) in enumerate(steps):
        await revision.migration.apply(conn, editor)
        if i == 0:
            await conn.execute(
                "INSERT INTO author (author_key) VALUES (7), (9); "
                "INSERT INTO mentorship (student_id, mentor_id) VALUES (7, 9); "
                "INSERT INTO book (title, author_id) VALUES ('Alice', 7), ('Bob', 7)",
            )
        assert await _catalog(conn) == catalog
        await _assert_rows(conn, revision.version, backfill)

    while steps:
        current, _ = steps.pop()
        await current.migration.unapply(conn, editor)
        if steps:
            previous, catalog = steps[-1]
            assert await _catalog(conn) == catalog
            await _assert_rows(conn, previous.version, backfill)
    assert await _catalog(conn) == ([], [], [])


@pytest.mark.postgres
@settings(max_examples=15, deadline=None)
@given(histories)
@example([BookSchema(compound="unique", pages=0), BookSchema(table="volume", pages=1)])
@example(
    [
        BookSchema(compound="index", pages=0, unique=True, default="a'\n雪"),
        BookSchema(
            title="subtitle",
            indexed=True,
            column="display_name",
            author_column="writer_ref",
            table="volume",
            pages=1,
            through="credits",
            mentor_key="advisor",
            enforce_pairs=False,
            unique_pairs=False,
        ),
    ],
)
async def test_postgres_migrations_match_clean_build_and_rollback(history):
    """An incremental build and every rollback must match a clean install."""
    # Pytest fixtures run once per test. Hypothesis also reruns shrinking
    # examples after failures, so each example needs its own files and DDL.
    # SELECT * intentionally changes shape inside a single transaction.
    # A cached asyncpg plan cannot be retried there after an ALTER TABLE.
    conn = await asyncpg.connect(DATABASE_URL, statement_cache_size=0)
    try:
        async with conn.transaction():
            with TemporaryDirectory() as folder:
                await _round_trip(conn, Path(folder), history)
    finally:
        await conn.close()
