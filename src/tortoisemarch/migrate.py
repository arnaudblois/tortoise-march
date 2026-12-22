"""Apply unapplied migrations, or render their SQL, for TortoiseMarch."""

from contextlib import asynccontextmanager
from dataclasses import dataclass
from functools import cached_property
from hashlib import sha256
from pathlib import Path
from types import ModuleType
from typing import Any
from urllib.parse import urlsplit

import asyncpg
import click
from tortoise import Tortoise
from tortoise.transactions import in_transaction

from tortoisemarch.base import BaseMigration
from tortoisemarch.conf import resolve_runtime_config
from tortoisemarch.exceptions import (
    ConfigError,
    InvalidMigrationError,
    MigrationApplyError,
    MigrationConnectionError,
)
from tortoisemarch.loader import (
    apply_migration_to_state,
    import_module_from_path,
    iter_migration_files,
)
from tortoisemarch.model_state import ProjectState
from tortoisemarch.recorder import MigrationRecorder
from tortoisemarch.schema_editor import PostgresSchemaEditor
from tortoisemarch.utils import safe_module_fragment


def _coerce_sql_statements(statements: str | list[str] | None) -> list[str]:
    """Normalize SQL preview results to a flat list of strings."""
    if statements is None:
        return []
    if isinstance(statements, str):
        return [statements]
    return list(statements)


def _format_db_target(conf: dict | None) -> str:
    """Describe the target without copying passwords or URL options into logs."""
    default = (conf or {}).get("connections", {}).get("default")
    if isinstance(default, str):
        try:
            url = urlsplit(default)
            host, port, database = url.hostname, url.port, url.path.lstrip("/")
        except ValueError:
            return "<unknown>"
    elif isinstance(default, dict):
        credentials = default.get("credentials", default)
        host = credentials.get("host")
        port = credentials.get("port")
        database = credentials.get("database", credentials.get("dbname", ""))
    else:
        return "<unknown>"
    return f"{host or 'localhost'}:{port or 5432}/{database}"


@asynccontextmanager
async def tortoise_context(conf: dict):
    """Init and teardown Tortoise for migrations."""
    await Tortoise.init(config=conf)
    try:
        yield
    finally:
        await Tortoise.close_connections()


def resolve_target_name(target: str, all_names: list[str]) -> str:
    """Resolve a user-provided target (number or prefix) to a migration name."""
    matches = [n for n in all_names if n.startswith(target)]
    if not matches:
        msg = f"Unknown migration target '{target}'. Available: {', '.join(all_names)}"
        raise InvalidMigrationError(msg)
    if len(matches) > 1:
        msg = f"Ambiguous migration target '{target}'. Matches: {', '.join(matches)}"
        raise InvalidMigrationError(msg)
    return matches[0]


@dataclass(frozen=True)
class _MigrationFile:
    """One file in the ordered plan, including its namespace in the recorder."""

    name: str
    path: Path

    @cached_property
    def source(self) -> bytes:
        # Keep a single snapshot for verification, replay and execution. A
        # concurrent edit must never produce a record for different code.
        return self.path.read_bytes()

    @cached_property
    def checksum(self) -> str:
        return sha256(self.source).hexdigest()

    @cached_property
    def module(self) -> ModuleType:
        return import_module_from_path(
            self.path,
            f"tm_mig_{safe_module_fragment(self.name)}",
            source=self.source,
        )

    def load_class(self) -> type:
        """Validate the migration entry point, including in fake mode."""
        migration = getattr(self.module, "Migration", None)
        if not isinstance(migration, type):
            msg = f"Migration file '{self.path.name}' has no 'Migration' class."
            raise InvalidMigrationError(msg)
        return migration


def migration_checksum(path: Path) -> str:
    """Return the SHA-256 checksum of the unmodified migration source."""
    return _MigrationFile(path.stem, path).checksum


def validate_applied_migration_checksums(
    applied_checksums: dict[str, str],
    current_checksums: dict[str, str],
) -> None:
    """Ensure applied migrations still exist and match on-disk checksums."""
    for name, recorded_checksum in applied_checksums.items():
        current_checksum = current_checksums.get(name)
        if current_checksum is None:
            msg = (
                f"Applied migration '{name}' is missing from disk.\n"
                "We treat applied migrations as immutable history, so we cannot "
                "continue safely."
            )
            raise InvalidMigrationError(msg)
        if current_checksum != recorded_checksum:
            msg = (
                f"Checksum mismatch for applied migration '{name}'.\n"
                "The file was modified after being applied. "
                "Create a new migration instead of editing applied history."
            )
            raise InvalidMigrationError(msg)


def plan_route(
    applied: set[str],
    all_names: list[str],
    target_name: str | None,
) -> tuple[str, list[str]]:
    """Compute direction and list of migrations to apply/unapply."""
    current_idx = _current_applied_index(applied, all_names)

    if target_name is None:
        pending = all_names[current_idx + 1 :]
        if not pending:
            return ("noop", [])
        return ("forward", pending)

    target_idx = all_names.index(target_name)

    if target_idx == current_idx:
        return ("noop", [])

    if target_idx > current_idx:
        return ("forward", all_names[current_idx + 1 : target_idx + 1])

    # backward
    return ("backward", list(reversed(all_names[target_idx + 1 : current_idx + 1])))


def _current_applied_index(applied: set[str], all_names: list[str]) -> int:
    """Return the index of the last contiguous applied migration.

    Migration application is strictly ordered. If we find a missing migration
    followed by later applied migrations, recorder history is inconsistent and
    we fail fast instead of silently skipping work.
    """
    current_idx = -1
    for idx, name in enumerate(all_names):
        if name in applied:
            current_idx = idx
            continue

        later_applied = [n for n in all_names[idx + 1 :] if n in applied]
        if later_applied:
            msg = (
                "Applied migration history contains gaps.\n"
                f"Missing migration: {name}\n"
                "Later migrations recorded as applied: "
                + ", ".join(later_applied)
                + "\n"
                "Repair recorder history so applied migrations are a contiguous "
                "prefix before running migrate."
            )
            raise InvalidMigrationError(msg)
        break

    return current_idx


def _replay(files: list[_MigrationFile]) -> ProjectState:
    """Reconstruct the state after the given prefix of the migration history."""
    state = ProjectState()
    for file in files:
        apply_migration_to_state(state, file.module)
    return state


def _collect_migration_files(
    location: Path,
    include_locations: list[dict[str, Any]],
) -> dict[str, _MigrationFile]:
    """Preserve include order and qualify names once, before planning a route."""
    sources = [(entry["label"], entry["path"]) for entry in include_locations]
    sources.append((None, location))
    files = {}
    for label, directory in sources:
        for path in iter_migration_files(directory):
            name = f"{label}:{path.stem}" if label else path.stem
            if name in files:
                msg = f"Duplicate migration name detected: {name}"
                raise InvalidMigrationError(msg)
            files[name] = _MigrationFile(name, path)
    return files


async def _render_sql(file: _MigrationFile, conn, *, reverse: bool) -> str:
    """Use the same preview protocol for show-sql and both migrate directions."""
    migration = file.load_class()
    if reverse:
        method = (
            "unapply_to_sql"
            if issubclass(migration, BaseMigration)
            else "to_sql_unapply"
        )
    else:
        method = "to_sql"
    render = getattr(migration, method, None)
    if not callable(render):
        kind = "rollback SQL" if reverse else "SQL"
        return f"-- No {kind} preview for custom migration"
    statements = await render(conn, PostgresSchemaEditor())
    return "\n".join(_coerce_sql_statements(statements))


async def show_migration_sql(
    migration_name: str,
    location: Path | None = None,
    *,
    reverse: bool = False,
) -> str:
    """Render SQL for one migration file without applying or recording it.

    Args:
        migration_name: Migration number prefix or full file stem.
        location: Optional migrations directory override.
        reverse: If True, render rollback SQL instead of forward SQL.

    Returns:
        The rendered SQL preview for the requested migration.

    Raises:
        InvalidMigrationError: If the migration cannot be resolved or loaded.

    """
    _tortoise_conf, location, include_locations = resolve_runtime_config(
        tortoise_conf={},
        location=location,
    )
    files = _collect_migration_files(location, include_locations)
    name = resolve_target_name(migration_name, list(files))
    text = await _render_sql(files[name], None, reverse=reverse)
    if text:
        click.echo(text)
    return text


async def _preview_route(route: list[_MigrationFile], *, reverse: bool) -> str:
    """Preview a route without running data migrations or changing the recorder."""
    conn = Tortoise.get_connection("default")
    previews = []
    for file in route:
        click.echo(
            f"⏪ Rolling back {file.name}" if reverse else f"🚀 Migration {file.name}",
        )
        text = await _render_sql(file, conn, reverse=reverse)
        if text:
            click.echo(text)
            previews.append(text)
        click.echo(f"💡 {file.name} SQL displayed (not executed)")
    return "\n".join(previews)


async def _fake_route(
    route: list[_MigrationFile],
    *,
    reverse: bool,
    rewrite_history: bool,
) -> None:
    """Commit a recorder-only change as one unit, including any history reset."""
    async with in_transaction("default"):
        if rewrite_history:
            click.secho(
                "⚠️  Rewriting migration recorder history (--rewrite-history). "
                "Use this only in development.",
                fg="yellow",
            )
            await MigrationRecorder.clear_all()
        for file in route:
            # Load each class even in fake mode so a broken file cannot be
            # marked applied. Never call apply, unapply or a RunPython hook.
            file.load_class()
            if reverse:
                await MigrationRecorder.unrecord_applied(file.name)
            else:
                await MigrationRecorder.record_applied(file.name, file.checksum)
    status = "unapplied" if reverse else "applied"
    for file in route:
        click.echo(f"⚡️ Marked {file.name} as {status} (fake)")


async def _execute_route(
    route: list[_MigrationFile],
    history: list[_MigrationFile],
    *,
    reverse: bool,
) -> None:
    """Commit each migration and its recorder entry in the same transaction."""
    state = _replay(history)
    editor = PostgresSchemaEditor()
    for file in route:
        migration = file.load_class()
        click.echo(
            f"⏪ Rolling back {file.name}" if reverse else f"🚀 Migration {file.name}",
        )
        kwargs = {}
        if issubclass(migration, BaseMigration):
            kwargs["state"] = state
        if reverse:
            history.pop()
            previous = _replay(history)
            if issubclass(migration, BaseMigration):
                kwargs["previous_state"] = previous

        try:
            async with in_transaction("default") as tx:
                if reverse:
                    await migration.unapply(tx, editor, **kwargs)
                    await MigrationRecorder.unrecord_applied(file.name)
                else:
                    await migration.apply(tx, editor, **kwargs)
                    await MigrationRecorder.record_applied(file.name, file.checksum)
        except asyncpg.PostgresError as exc:
            msg = f"Migration {file.name} failed: {exc}"
            raise MigrationApplyError(msg) from exc
        if reverse:
            state = previous
            click.echo(f"✅ Rolled back {file.name}")
        else:
            click.echo(f"✅ Migration {file.name} applied")


async def migrate(  # noqa: PLR0913
    tortoise_conf: dict | None = None,
    location: Path | None = None,
    *,
    sql: bool = False,
    fake: bool = False,
    target: str | None = None,
    rewrite_history: bool = False,
) -> str | None:
    """Apply all unapplied migrations in order.

    Args:
        tortoise_conf: Optional Tortoise ORM config. If omitted, read from pyproject.
        location: Migrations directory. If omitted, read from pyproject.
        sql: If True, print and return the SQL that would run (no execution).
        fake: If True, mark migrations as applied/unapplied without running them.
        target: Optional migration name/number to migrate to (forward/backward).
        rewrite_history: If True, plan from an empty history and atomically
            replace the recorder with the selected files. Requires fake mode
            and is intended for local development only.

    Returns:
        Concatenated SQL string when `sql=True`, otherwise `None`.

    Raises:
        ConfigError: If options are invalid (e.g., sql and fake together).
        InvalidMigrationError: If a migration module is malformed.
        MigrationConnectionError: If the database is unreachable.
        MigrationApplyError: If PostgreSQL rejects a migration statement.

    """
    if sql and fake:
        msg = "Options --sql and --fake are mutually exclusive."
        raise ConfigError(msg)
    if rewrite_history and not fake:
        msg = "Option --rewrite-history requires --fake."
        raise ConfigError(msg)

    tortoise_conf, location, include_locations = resolve_runtime_config(
        tortoise_conf=tortoise_conf,
        location=location,
    )

    files = _collect_migration_files(location, include_locations)
    all_names = list(files)
    target_name = resolve_target_name(target, all_names) if target else None
    checksums = {name: file.checksum for name, file in files.items()}

    try:
        async with tortoise_context(tortoise_conf):
            if not sql:
                await MigrationRecorder.ensure_table()

            applied = {}
            if not rewrite_history and (not sql or await MigrationRecorder.exists()):
                applied = await MigrationRecorder.list_applied_with_checksums()
                validate_applied_migration_checksums(applied, checksums)

            direction, names = plan_route(set(applied), all_names, target_name)
            route = [files[name] for name in names]
            reverse = direction == "backward"

            if direction == "noop" and not rewrite_history:
                if target_name is None:
                    click.echo("✅ No pending migrations.")
                else:
                    click.echo(f"✅ Already at migration {target_name}")
            elif sql:
                return await _preview_route(route, reverse=reverse)
            elif fake:
                await _fake_route(
                    route,
                    reverse=reverse,
                    rewrite_history=rewrite_history,
                )
            else:
                # plan_route checked that the applied files form a contiguous prefix.
                history = [files[name] for name in all_names[: len(applied)]]
                await _execute_route(route, history, reverse=reverse)
    except (OSError, asyncpg.PostgresError) as exc:
        msg = (
            "Could not connect to the database for migrations.\n"
            f"Target: {_format_db_target(tortoise_conf)}\n"
            f"Underlying error: {exc.__class__.__name__}: {exc}"
        )
        raise MigrationConnectionError(msg) from exc

    return "" if sql else None
