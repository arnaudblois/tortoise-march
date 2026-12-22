"""Generate a migration by comparing replayed history with registered models.

Generation is offline. The CLI initializes the ORM against in-memory SQLite to
resolve relation metadata, while the schema editor emits PostgreSQL operations.
A live database may have fewer applied migrations than the files on disk.
"""

import copy
from contextlib import nullcontext
from pathlib import Path
from typing import Any

import click
from tortoise import Tortoise
from tortoise.exceptions import ConfigurationError

from tortoisemarch.conf import resolve_runtime_config
from tortoisemarch.constraints import FieldRef
from tortoisemarch.database_defaults import needs_temporary_default
from tortoisemarch.differ import diff_states, score_candidate
from tortoisemarch.exceptions import InvalidMigrationError
from tortoisemarch.extractor import extract_project_state
from tortoisemarch.loader import load_migration_state
from tortoisemarch.model_state import ConstraintKind, ManyToManyState, ProjectState
from tortoisemarch.operations import (
    AddField,
    AlterField,
    AlterManyToMany,
    CreateModel,
    RenameField,
    RenameModel,
)
from tortoisemarch.schema_editor import PostgresSchemaEditor
from tortoisemarch.schema_filtering import (
    FK_TYPES,
    INTEGER_RANK,
    supports_type_change,
    uses_explicit_field_options,
)
from tortoisemarch.writer import (
    migration_lock,
    preview_migration_filename,
    write_migration,
)


def _has_db_initialisable_default(opts: dict[str, Any]) -> bool:
    """Check that ADD COLUMN can supply a non-NULL value for existing rows."""
    db_default = opts.get("db_default")
    if isinstance(db_default, dict):
        return db_default.get("value") is not None or needs_temporary_default(opts)
    # Legacy operations put SQL literals and expressions in the default slot.
    return db_default is not None or opts.get("default") not in (
        None,
        "python_callable",
    )


def _model_allowed_schema_names(model_state) -> tuple[set[str], set[str]]:
    """Return the logical and physical names that model-level objects may reference."""
    logical_names = {fs.name.lower() for fs in model_state.field_states.values()}
    physical_names: set[str] = set()
    for field_state in model_state.field_states.values():
        db_column = field_state.db_column
        column_name = str(db_column).lower() if db_column else field_state.name.lower()
        physical_names.add(column_name)
        if field_state.field_type in FK_TYPES:
            physical_names.add(f"{field_state.name.lower()}_id")
    return logical_names, physical_names


def _append_unknown_columns(
    problems: list[str],
    *,
    model_name: str,
    columns: tuple[str, ...],
    logical_names: set[str],
    physical_names: set[str],
) -> None:
    """Record any model-level object columns that do not map to real schema names."""
    for column in columns:
        cname = str(column).lower()
        if cname not in logical_names and cname not in physical_names:
            problems.append(f"{model_name}.{column}")


def _validate_index_columns(state: ProjectState) -> None:
    """Ensure model-level schema objects refer to real fields/columns."""
    problems: list[str] = []
    for ms in state.model_states.values():
        logical_names, physical_names = _model_allowed_schema_names(ms)

        for index in ms.indexes:
            # CreateIndex currently persists only names, columns and uniqueness.
            # Discarding a predicate would silently index a different set of rows.
            if index.index_type or index.extra:
                msg = (
                    f"Unsupported index on {ms.name} {index.columns!r}. "
                    "Only plain field indexes without a custom method or "
                    "predicate can be generated."
                )
                raise InvalidMigrationError(msg)
            _append_unknown_columns(
                problems,
                model_name=ms.name,
                columns=index.columns,
                logical_names=logical_names,
                physical_names=physical_names,
            )

        for constraint in ms.constraints:
            if constraint.kind == ConstraintKind.UNIQUE:
                _append_unknown_columns(
                    problems,
                    model_name=ms.name,
                    columns=constraint.columns,
                    logical_names=logical_names,
                    physical_names=physical_names,
                )
                continue
            if constraint.kind == ConstraintKind.EXCLUDE:
                _append_unknown_columns(
                    problems,
                    model_name=ms.name,
                    columns=tuple(
                        expression.name
                        for expression, _ in constraint.expressions
                        if isinstance(expression, FieldRef)
                    ),
                    logical_names=logical_names,
                    physical_names=physical_names,
                )

    if problems:
        msg = (
            "Invalid index definitions detected (unknown fields/columns):\n"
            "  - " + "\n  - ".join(problems) + "\n\n"
            "Fix model-level indexes / constraints to reference existing fields "
            "or explicit db_column names."
        )
        raise InvalidMigrationError(msg)


def _validate_non_nullable_adds_and_warn_alters(operations: list[Any]) -> None:
    """Separate an ADD COLUMN backfill from a change to an existing column."""
    created = {op.name for op in operations if isinstance(op, CreateModel)}
    problems_add = [
        f"{op.model_name}.{op.field_name}"
        for op in operations
        if isinstance(op, AddField)
        and op.model_name not in created
        and not op.options.get("null")
        and not _has_db_initialisable_default(op.options)
    ]
    # A default only affects future writes. Even SET DEFAULT followed by SET
    # NOT NULL would fail if existing rows still contained NULL.
    risky_alters = [
        f"{op.model_name}.{op.field_name}"
        for op in operations
        if isinstance(op, AlterField)
        and op.old_options.get("null")
        and op.new_options.get("null") is False
    ]

    if problems_add:
        msg = (
            "Cannot generate migration:\n"
            "You added a non-nullable field without a default "
            "(cannot backfill existing rows).\n"
            "Callable Python defaults (e.g. timezone.now) "
            "cannot backfill existing rows automatically.\n"
            "Fix by adding a default or use this safe sequence:\n"
            "  1) Add the field as nullable.\n"
            "  2) Create a data migration to backfill it "
            "(run: tortoisemarch makemigrations --empty).\n"
            "  3) Make the field non-nullable and re-run makemigrations.\n\n"
            "Problems:\n  - " + "\n  - ".join(problems_add)
        )
        raise InvalidMigrationError(msg)

    if risky_alters:
        click.echo(
            "⚠️  About to make fields NOT NULL.\n"
            "Defaults do not change existing NULL values.\n"
            "This is allowed only if you backfill NULL values first "
            "(typically via a data migration / RunPython).\n\n"
            "Affected fields:\n  - " + "\n  - ".join(risky_alters),
        )
        proceed = _safe_input("Proceed anyway? [y/N]", default=False)
        if not proceed:
            msg = (
                "Migration cancelled.\n"
                "Backfill NULL values first (data migration), "
                "then re-run makemigrations."
            )
            raise InvalidMigrationError(msg)


def _normalize_alter_options(opts: dict[str, Any]) -> dict[str, Any]:
    """Normalize AlterField options for diffing."""
    normalized = dict(opts)
    if "type" not in normalized and "field_type" in normalized:
        normalized["type"] = normalized["field_type"]
    normalized.pop("field_type", None)
    return normalized


def _collect_column_renames(operations: list[Any]) -> set[tuple[str, str, str]]:
    """Collect physical column renames used when validating FK target changes."""
    column_renames = set()
    for op in operations:
        if isinstance(op, AlterField):
            old_column = op.old_options.get("db_column") or op.field_name
            new_column = op.new_options.get("db_column") or op.new_name or op.field_name
            if old_column != new_column:
                column_renames.add((op.db_table, old_column, new_column))
        elif isinstance(op, RenameField):
            column_renames.add(
                (
                    op.db_table,
                    op.old_db_column or op.old_name,
                    op.new_db_column or op.new_name,
                ),
            )
    return column_renames


def _unsupported_alter_options(
    op: AlterField,
    table_renames: set[tuple[str, str]],
    column_renames: set[tuple[str, str, str]],
) -> set[str]:
    """Return changes the SQL renderer cannot safely perform in one step."""
    old = _normalize_alter_options(op.old_options)
    new = _normalize_alter_options(op.new_options)
    changed = {key for key in old.keys() | new.keys() if old.get(key) != new.get(key)}
    # Some metadata only affects the historical ORM. The schema editor handles
    # the remaining common column flags directly.
    unsupported = changed - {
        "auto_now",
        "auto_now_add",
        "related_model",
        "default_callable",
        "null",
        "default",
        "db_default",
        "index",
        "unique",
    }
    old_type, new_type = old.get("type"), new.get("type")
    if supports_type_change(old_type, new_type):
        unsupported.discard("type")
        if old_type == "CharField":
            unsupported.discard("max_length")
        if (
            old_type in INTEGER_RANK
            and old.get("primary_key")
            and new.get("primary_key")
        ):
            unsupported.discard("generated")

    if (old.get("related_table"), new.get("related_table")) in table_renames:
        unsupported.discard("related_table")
    if op.new_name or op.explicit or uses_explicit_field_options(old, new):
        unsupported.discard("db_column")

    if old_type == new_type and old_type in FK_TYPES:
        unsupported -= {"db_constraint", "on_delete", "named_fk"}
        target = (
            new.get("related_table"),
            old.get("referenced_column") or old.get("to_field"),
            new.get("referenced_column") or new.get("to_field"),
        )
        # PostgreSQL follows a target-column rename automatically. Rebuilding
        # the FK at the same time would depend on which table is altered first.
        rebuild = op.new_name or changed & {"db_constraint", "on_delete", "db_column"}
        if target in column_renames and not rebuild:
            unsupported -= {"referenced_column", "to_field"}
    return unsupported


def _validate_safe_alters(operations: list[Any]) -> None:
    """Reject alterations requiring a custom migration before writing a file."""
    related_table_renames = {
        (op.old_db_table, op.new_db_table)
        for op in operations
        if isinstance(op, RenameModel)
    }

    column_renames = _collect_column_renames(operations)

    problems: list[str] = []
    for op in operations:
        if isinstance(op, AlterManyToMany):
            PostgresSchemaEditor().sql_alter_many_to_many(
                ManyToManyState.from_dict(op.old_relationship),
                ManyToManyState.from_dict(op.new_relationship),
            )
        if not isinstance(op, AlterField):
            continue

        diffs = _unsupported_alter_options(op, related_table_renames, column_renames)
        if diffs:
            keys = ", ".join(sorted(diffs))
            problems.append(f"{op.model_name}.{op.field_name} ({keys})")

    if problems:
        msg = (
            "Cannot generate migration:\n"
            "Unsupported AlterField changes detected. Use a custom "
            "RunPython migration for these changes.\n\n"
            "Problems:\n  - " + "\n  - ".join(problems)
        )
        raise InvalidMigrationError(msg)


def _input_int(prompt: str, default: int = 0, max_value: int | None = None) -> int:
    try:
        raw = input(f"{prompt} ").strip()
    except (EOFError, KeyboardInterrupt):
        return default
    if not raw:
        return default
    try:
        val = int(raw, 10)
    except ValueError:
        return default
    if max_value is not None and (val < 0 or val > max_value):
        return default
    return val


def _summarize_opts(opts: dict[str, Any]) -> str:
    keys = [
        "type",
        "null",
        "unique",
        "index",
        "primary_key",
        "max_length",
        "max_digits",
        "decimal_places",
        "db_column",
        "related_table",
        "to_field",
        "on_delete",
        "referenced_type",
    ]
    return ", ".join(
        f"{k}={opts[k]!r}" for k in keys if k in opts and opts[k] is not None
    )


def _choose_renames_interactive(  # noqa: C901
    from_state,
    to_state,
    *,
    min_score: float = 40.0,
) -> dict[str, dict[str, str]]:
    """Return {model_key: {old_name: new_name}} after interactive selection.

    We:
      1) Build candidate lists (compatible-type) for each removed field with scores.
      2) Order removed fields by their best candidate score (desc) so we ask
         the most likely first.
      3) For each removed field, first offer a quick Y/n for the best pair,
         then (if declined) show a numbered menu of remaining candidates plus
         0 = none.
    """
    rename_map: dict[str, dict[str, str]] = {}

    for model_key in sorted(
        from_state.model_states.keys() & to_state.model_states.keys(),
    ):
        old_fields = from_state.model_states[model_key].field_states
        new_fields = to_state.model_states[model_key].field_states

        removed = [n for n in old_fields if n not in new_fields]
        added = [n for n in new_fields if n not in old_fields]
        if not removed or not added:
            continue

        # Build candidates per removed field
        candidates: dict[str, list[tuple[str, float]]] = {}
        for old_name in removed:
            old_fs = old_fields[old_name]
            scored: list[tuple[str, float]] = []
            for new_name in added:
                new_fs = new_fields[new_name]
                s = score_candidate(old_name, old_fs, new_name, new_fs)
                if s >= min_score:
                    scored.append((new_name, s))
            scored.sort(key=lambda t: t[1], reverse=True)
            if scored:
                candidates[old_name] = scored

        if not candidates:
            continue

        # Process removed fields in order of best-guess confidence
        order = sorted(
            candidates.keys(),
            key=lambda name: candidates[name][0][1] if candidates[name] else -1.0,
            reverse=True,
        )
        used_new: set[str] = set()
        model_label = (
            to_state.model_states.get(model_key) or from_state.model_states[model_key]
        ).name

        for old_name in order:
            options = [(n, s) for (n, s) in candidates[old_name] if n not in used_new]
            if not options:
                continue

            best_new, best_score = options[0]
            old_fs = old_fields[old_name]
            summary_old = _summarize_opts({"type": old_fs.field_type, **old_fs.options})
            new_fs = new_fields[best_new]
            summary_new = _summarize_opts({"type": new_fs.field_type, **new_fs.options})
            click.echo(
                f"🔎 [{model_label}] Possible rename: {old_name} → {best_new}  "
                f"(score {best_score:.1f})\n"
                f"    old: {summary_old}\n"
                f"    new: {summary_new}",
            )
            accept = _safe_input("    Accept this rename? [Y/n]", default=True)
            if accept:
                rename_map.setdefault(model_key, {})[old_name] = best_new
                used_new.add(best_new)
                continue

            # Offer menu of remaining candidates (including the best as #1)
            click.echo(f"    Choose target for '{old_name}' (0 = none):")
            for idx, (n, s) in enumerate(options, start=1):
                fs_new = new_fields[n]
                summary = _summarize_opts({"type": fs_new.field_type, **fs_new.options})
                click.echo(f"      {idx}) {n}  (score {s:.1f})  {summary}")
            choice = _input_int("    Enter number", default=0, max_value=len(options))
            if choice:
                chosen = options[choice - 1][0]
                rename_map.setdefault(model_key, {})[old_name] = chosen
                used_new.add(chosen)
    return rename_map


def _safe_input(prompt: str, *, default: bool = False) -> bool:
    """Ask a yes/no question via input(), returning a bool safely.

    Behavior:
      - Returns `default` on empty input, EOF, or Ctrl-C.
      - Accepts: y/yes/1/true/t  -> True
                 n/no/0/false/f  -> False
    """
    try:
        raw = input(f"{prompt} ").strip().lower()
    except (EOFError, KeyboardInterrupt):
        return default

    if not raw:
        return default

    truthy = {"y", "yes", "1", "true", "t"}
    falsy = {"n", "no", "0", "false", "f"}

    if raw in truthy:
        return True
    if raw in falsy:
        return False
    return default


def _tortoise_conf_for_introspection(conf: dict[str, Any]) -> dict[str, Any]:
    """Return a *copy* of the Tortoise config using in-memory SQLite.

    We only need models and metadata for makemigrations, not a real DB.
    So we keep the same apps, but point every connection to sqlite://:memory:.
    """
    conf_copy: dict[str, Any] = copy.deepcopy(conf)
    conns = conf_copy.setdefault("connections", {})
    for name in list(conns.keys()):
        conns[name] = "sqlite://:memory:"
    return conf_copy


def _validate_related_models(
    state: ProjectState,
    *,
    app_labels: set[str],
    module_prefixes: set[str],
) -> None:
    """Ensure related_model strings reference known app labels when dotted."""
    allowed_prefixes = app_labels | module_prefixes
    for ms in state.model_states.values():
        for fs in ms.field_states.values():
            rm = getattr(fs, "related_model", None)
            if not rm or not isinstance(rm, str):
                continue
            if "." not in rm:
                continue
            prefix = rm.split(".", 1)[0]
            if prefix not in allowed_prefixes:
                msg = (
                    f"Foreign key {ms.name}.{fs.name} refers to '{rm}', "
                    f"but no app named '{prefix}' is registered. "
                    f"Registered apps: {sorted(app_labels)}. "
                    "Update the FK string to use a valid app label."
                )
                raise InvalidMigrationError(msg)


def _validate_unique_db_tables(state: ProjectState) -> None:
    buckets: dict[str, list[str]] = {}
    for model_key, ms in state.model_states.items():
        table = ms.db_table.lower()
        buckets.setdefault(table, []).append(model_key)

    conflicts = {table: names for table, names in buckets.items() if len(names) > 1}
    if not conflicts:
        return

    lines = [
        f"  {table}: {', '.join(sorted(names))}"
        for table, names in sorted(conflicts.items())
    ]
    msg = "Conflicting db_table names detected:\n" + "\n".join(lines)
    raise InvalidMigrationError(msg)


def _prepare_migrations_dir(location: Path | str) -> Path:
    location = Path(location)
    location.mkdir(parents=True, exist_ok=True)
    init_file = location / "__init__.py"
    init_file.touch(exist_ok=True)
    if init_file.stat().st_size == 0:
        init_file.write_text(
            '"""Directory for TortoiseMarch migrations."""\n',
            encoding="utf-8",
        )
    return location


async def _init_tortoise_apps(tortoise_conf: dict[str, Any]) -> None:
    try:
        await Tortoise.init(config=tortoise_conf)
    except ConfigurationError as exc:
        await Tortoise._reset_apps()  # noqa: SLF001
        msg = f"Tortoise could not initialise apps due to configuration errors. {exc}"
        raise InvalidMigrationError(msg) from exc


def _handle_empty_migration(
    *,
    empty: bool,
    check_only: bool,
    migrations_dir: Path,
    name: str | None,
) -> bool:
    if not empty:
        return False
    if check_only:
        filename = preview_migration_filename(
            [],
            migrations_dir=migrations_dir,
            name=name,
            empty=True,
        )
        msg = (
            "makemigrations --check-only: migration would be created.\n"
            f"  - {filename}"
        )
        raise InvalidMigrationError(msg)
    click.echo("✍️  Creating empty migration...")
    write_migration([], migrations_dir=migrations_dir, name=name, empty=True)
    return True


def _collect_module_prefixes(apps: dict[str, Any]) -> set[str]:
    module_prefixes: set[str] = set()
    for models in apps.values():
        for cls in models.values():
            mod = getattr(cls, "__module__", "")
            if mod:
                module_prefixes.add(mod.split(".", 1)[0])
    return module_prefixes


def _build_operations(
    old_state: ProjectState,
    new_state: ProjectState,
    *,
    apps: dict[str, Any],
) -> list[Any]:
    _validate_unique_db_tables(new_state)

    module_prefixes = _collect_module_prefixes(apps)
    _validate_related_models(
        new_state,
        app_labels=set(apps.keys()),
        module_prefixes=module_prefixes,
    )
    _validate_index_columns(new_state)
    rename_map = _choose_renames_interactive(old_state, new_state)
    operations = diff_states(old_state, new_state, rename_map=rename_map or {})
    _validate_non_nullable_adds_and_warn_alters(operations)
    _validate_safe_alters(operations)
    return operations


def _write_or_check_operations(
    operations: list[Any],
    *,
    check_only: bool,
    migrations_dir: Path,
    name: str | None,
) -> None:
    if not operations:
        click.echo("✅ No changes detected.")
        return
    if check_only:
        filename = preview_migration_filename(
            operations,
            migrations_dir=migrations_dir,
            name=name,
        )
        msg = (
            "makemigrations --check-only: migrations would be created.\n"
            f"  - {filename}"
        )
        raise InvalidMigrationError(msg)
    click.echo(f"✍️  Writing migration with {len(operations)} operations...")
    write_migration(operations, migrations_dir=migrations_dir, name=name)


async def makemigrations(
    tortoise_conf: dict | None = None,
    location: Path | None = None,
    name: str | None = None,
    *,
    empty: bool = False,
    check_only: bool = False,
) -> None:
    """Run the makemigrations workflow.

    Args:
        tortoise_conf: Optional Tortoise ORM config mapping. If omitted, it is
            loaded from `pyproject.toml` via `load_config()`.
        location: Optional migrations directory. If omitted, it is loaded from
            `pyproject.toml` (and created by the writer if needed).
        empty: If True, create an empty migration file with a RunPython stub.
        name: Optional suffix for the migration filename (slugified by writer).
        check_only: If True, error out if a migration would be written.

    Raises:
        InvalidMigrationError: Invalid history or model changes, or a pending
            migration when check_only is enabled.

    """
    # 1) Resolve configuration
    tortoise_conf, location, include_locations = resolve_runtime_config(
        tortoise_conf=tortoise_conf,
        location=location,
    )
    # Checks should also work on read-only checkouts and must leave an absent
    # migration directory absent. Included histories are still required.
    tortoise_conf = _tortoise_conf_for_introspection(conf=tortoise_conf)

    # Init the Tortoise apps so extractor can see the models
    await _init_tortoise_apps(tortoise_conf)

    try:
        # Serialize history discovery with publication so a waiting generator
        # diffs the newly written file instead of repeating its operations.
        with nullcontext() if check_only else migration_lock(location):
            if not check_only:
                location = _prepare_migrations_dir(location)
            # 2) Empty migration scaffold
            if _handle_empty_migration(
                empty=empty,
                check_only=check_only,
                migrations_dir=location,
                name=name,
            ):
                return

            # 3) Compute operations by diffing old vs new state
            old_state = load_migration_state(
                migration_dir=location if location.exists() else None,
                include_dirs=[(e["label"], e["path"]) for e in include_locations],
            )
            new_state = extract_project_state(apps=Tortoise.apps)
            operations = _build_operations(old_state, new_state, apps=Tortoise.apps)

            # 4) Write or noop
            _write_or_check_operations(
                operations,
                check_only=check_only,
                migrations_dir=location,
                name=name,
            )
    finally:
        await Tortoise.close_connections()
