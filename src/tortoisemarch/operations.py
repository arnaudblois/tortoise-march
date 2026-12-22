"""Define schema migration operations.

Each operation describes *what* should change in the schema (e.g., create a
table, add/alter/rename a column). The concrete execution and SQL rendering
are delegated to the active `SchemaEditor` (e.g., Postgres).
"""

import hashlib
import inspect
from abc import ABC, abstractmethod
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field, replace
from typing import Any

from tortoisemarch.exceptions import NotReversibleMigrationError
from tortoisemarch.extensions import (
    PostgresExtension,
    normalize_postgres_extension,
    normalize_postgres_extensions,
)
from tortoisemarch.model_state import (
    ConstraintKind,
    ConstraintState,
    FieldState,
    IndexState,
    ManyToManyState,
    ModelState,
    ProjectState,
)
from tortoisemarch.schema_filtering import (
    FK_TYPES,
    _value_for_migration_code,
    column_sort_key,
    compact_opts_for_code,
    is_schema_field_type,
    supports_type_change,
    uses_explicit_field_options,
)


def _lc(name: str) -> str:
    """Return a normalized key for field_states lookup."""
    return name.lower()


def _changed_only(old: dict, new: dict) -> tuple[dict[str, Any], dict[str, Any]]:
    """Return key/value pairs that differ between two option dicts."""
    keys = sorted(set(old) | set(new))
    old_out: dict[str, Any] = {}
    new_out: dict[str, Any] = {}
    for k in keys:
        if old.get(k) != new.get(k):
            old_out[k] = old.get(k)
            new_out[k] = new.get(k)
    return old_out, new_out


def _sanitize_options_for_code(opts: dict[str, Any]) -> dict[str, Any]:
    """Normalise option values so they are safe to embed in migration code."""
    clean: dict[str, Any] = {}
    for k, v in opts.items():
        clean[k] = _value_for_migration_code(v)
    return clean


def _normalize_type_key_for_code(opts: dict[str, Any]) -> dict[str, Any]:
    """Return options with `field_type` normalized to `type` for codegen.

    Runtime paths accept both keys, but generated migrations should keep using
    the canonical `type` spelling so code rendering and reloading stay aligned.
    """
    normalized = dict(opts)
    if "type" not in normalized and "field_type" in normalized:
        normalized["type"] = normalized.pop("field_type")
    return normalized


def _field_type_from_options(options: dict[str, Any]) -> str | None:
    """Return the abstract field type encoded in an AlterField payload."""
    return options.get("type") or options.get("field_type")


def _raise_if_reverse_type_change_unsupported(
    old_options: dict[str, Any],
    new_options: dict[str, Any],
) -> None:
    """Refuse rollback when reversing the stored type transition is unsafe."""
    old_type = _field_type_from_options(old_options)
    new_type = _field_type_from_options(new_options)
    if not old_type or not new_type or supports_type_change(new_type, old_type):
        return

    msg = (
        "AlterField cannot be reversed automatically because the type change "
        f"from {old_type} to {new_type} is not supported in reverse."
    )
    raise NotReversibleMigrationError(msg)


def _prune_options_for_field_type(
    field_type: str,
    options: dict[str, Any],
) -> dict[str, Any]:
    """Drop type-specific options that are invalid for the resulting field type.

    `field_type` here is the destination type after applying AlterField.
    We keep this intentionally minimal: we only prune options that we know can
    leak from a previous type and cause persistent diff churn after migration
    replay. This preserves existing partial-alter semantics for all other keys.
    """
    pruned = dict(options)
    length_bound_types = {"CharField", "CharEnumField"}
    if field_type not in length_bound_types and not (
        field_type in FK_TYPES and pruned.get("referenced_type") == "CharField"
    ):
        pruned.pop("max_length", None)
    return pruned


def _constraint_from_payload(
    payload: ConstraintState | dict[str, Any],
) -> ConstraintState:
    """Normalize constraint payloads passed by migrations into ConstraintState."""
    if isinstance(payload, ConstraintState):
        return payload
    return ConstraintState.from_dict(payload)


def _extension_from_payload(
    payload: PostgresExtension | str | dict[str, Any],
) -> PostgresExtension:
    """Normalize extension payloads passed by migrations into PostgresExtension."""
    return normalize_postgres_extension(
        payload,
        error_context="Migration extension",
    )


def _normalize_field_name_hints(values: tuple[str, ...] | list[str]) -> tuple[str, ...]:
    """Normalize field-name hint payloads into a deterministic tuple."""
    return tuple(sorted({str(value).lower() for value in values}))


def _preserve_fk_metadata_for_on_delete_change(
    old_source: dict[str, Any],
    new_source: dict[str, Any],
    old_changed: dict[str, Any],
    new_changed: dict[str, Any],
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Keep FK metadata needed to replay compact `on_delete` alters safely."""
    if old_changed.get("on_delete") == new_changed.get("on_delete"):
        return old_changed, new_changed

    keep_keys = {"related_table", "to_field", "db_column", "referenced_type"}
    for key in sorted(keep_keys):
        if key in old_source:
            old_changed[key] = old_source[key]
        if key in new_source:
            new_changed[key] = new_source[key]
    return old_changed, new_changed


def _preserve_alter_context(
    old_opts: dict,
    new_opts: dict,
    old_changed: dict,
    new_changed: dict,
    *,
    new_name: str | None,
) -> tuple[dict, dict]:
    """Keep the physical context needed to replay and reverse modern alterations."""
    context_keys = {"db_default", "generated", "db_column", "default"}
    # UNIQUE suppresses a redundant non-unique index. Changing either flag
    # requires the other flag on both sides, even if it did not itself change.
    if new_name or {"db_column", "index", "unique"} & old_changed.keys():
        context_keys.update({"unique", "index", "primary_key"})
    if old_opts["type"] in FK_TYPES or new_opts["type"] in FK_TYPES:
        context_keys.update(
            {
                "related_table",
                "to_field",
                "referenced_column",
                "db_constraint",
                "named_fk",
                "on_delete",
                "referenced_type",
            },
        )
    if old_opts.get("generated") or new_opts.get("generated"):
        context_keys.add("primary_key")
    for key in sorted(context_keys):
        if key in old_opts or key in new_opts:
            old_changed[key] = old_opts.get(key)
            new_changed[key] = new_opts.get(key)
    # None values explicitly clear old metadata during state replay.
    old_changed = {
        k: v
        for k, v in old_changed.items()
        if v is not None or new_changed.get(k) is not None
    }
    new_changed = {
        k: v
        for k, v in new_changed.items()
        if v is not None or old_changed.get(k) is not None
    }
    return old_changed, new_changed


def physical_fk_constraint_name(db_table: str, column_name: str) -> str:
    """Give long identifiers a stable suffix derived from the uncut names."""
    name = f"{db_table.lower()}_{column_name}_fkey"
    encoded = name.encode("utf-8")
    if len(encoded) <= 63:  # noqa: PLR2004 - PostgreSQL identifier byte limit
        return name
    digest = hashlib.sha256(encoded).hexdigest()[:16]
    suffix = f"_{digest}_fkey"
    prefix = encoded[: 63 - len(suffix)].decode("utf-8", errors="ignore")
    return prefix + suffix


def legacy_fk_constraint_name(db_table: str, column_name: str) -> str:
    """Reproduce the previous name calculation for unversioned SQL replay."""
    table = db_table.lower().encode("utf-8")
    column = column_name.encode("utf-8")
    table_length, column_length = len(table), len(column)
    # PostgreSQL reserves bytes for the two underscores and the fkey suffix,
    # shortening the longer component until the name fits NAMEDATALEN - 1.
    available_bytes = 63 - len("__fkey")
    while table_length + column_length > available_bytes:
        if table_length > column_length:
            table_length -= 1
        else:
            column_length -= 1
    table_part = table[:table_length].decode("utf-8", errors="ignore")
    column_part = column[:column_length].decode("utf-8", errors="ignore")
    return f"{table_part}_{column_part}_fkey"


def default_index_name(db_table: str, columns: tuple[str, ...], *, unique: bool) -> str:
    """Return a stable index name given table/columns/uniqueness."""
    cols = "_".join(c.lower() for c in columns)
    suffix = "uniq" if unique else "idx"
    return f"{db_table.lower()}_{cols}_{suffix}"


def default_constraint_name(db_table: str, constraint: ConstraintState) -> str:
    """Return a stable physical name for a constraint when no name is provided."""
    if constraint.kind == ConstraintKind.UNIQUE:
        return default_index_name(db_table, constraint.columns, unique=True)
    if constraint.kind == ConstraintKind.CHECK:
        digest = hashlib.sha256(constraint.check.encode("utf-8")).hexdigest()[:8]
        return f"{db_table.lower()}_{digest}_check"

    payload = repr(
        (
            constraint.expressions,
            constraint.index_type,
            constraint.condition,
        ),
    )
    digest = hashlib.sha256(payload.encode("utf-8")).hexdigest()[:8]
    return f"{db_table.lower()}_{digest}_excl"


def constraint_db_name(db_table: str, constraint: ConstraintState) -> str:
    """Return the concrete database name for a constraint."""
    return constraint.name or default_constraint_name(db_table, constraint)


class Operation(ABC):
    """Base class for all schema migration operations."""

    @abstractmethod
    async def apply(self, conn, schema_editor) -> None:
        """Apply this operation using the provided `SchemaEditor`."""

    @abstractmethod
    async def unapply(self, conn, schema_editor) -> None:
        """Reverse this operation, when possible."""

    @abstractmethod
    def mutate_state(self, state: ProjectState) -> None:
        """Update the in-memory `ProjectState` to reflect this operation."""

    @abstractmethod
    def to_code(self) -> str:
        """Return a Python expression that reconstructs this operation."""

    async def to_sql(self, conn, schema_editor) -> list[str]:
        """Return SQL statements for this operation (no execution).

        Concrete operations override this to return a list of SQL strings.
        """
        _ = conn, schema_editor
        msg = f"{self.__class__.__name__} has no SQL renderer"
        raise NotImplementedError(msg)

    async def to_sql_unapply(self, conn, schema_editor) -> list[str]:
        """Return SQL statements to reverse this operation (no execution)."""
        _ = conn, schema_editor
        msg = f"{self.__class__.__name__} has no rollback SQL renderer"
        raise NotImplementedError(msg)


# ---------------------------------------------------------------------------


@dataclass
class AddExtension(Operation):
    """Install a PostgreSQL extension required by later schema operations."""

    extension: PostgresExtension | str | dict[str, Any]

    def __post_init__(self) -> None:
        """Normalize the extension payload so migrations stay deterministic."""
        self.extension = _extension_from_payload(self.extension)

    async def apply(self, conn, schema_editor) -> None:
        """Create the extension if it is not already installed."""
        await schema_editor.add_extension(conn, name=self.extension.name)

    async def unapply(self, conn, schema_editor) -> None:
        """Drop the installed extension."""
        await schema_editor.drop_extension(conn, name=self.extension.name)

    async def to_sql(self, conn, schema_editor) -> list[str]:
        """Return SQL to create the extension."""
        _ = conn
        return [schema_editor.sql_add_extension(name=self.extension.name)]

    async def to_sql_unapply(self, conn, schema_editor) -> list[str]:
        """Return SQL to drop the extension."""
        _ = conn
        return [schema_editor.sql_drop_extension(name=self.extension.name)]

    def mutate_state(self, state: ProjectState) -> None:
        """Track the extension requirement in the in-memory project state."""
        state.extensions = normalize_postgres_extensions(
            [*state.extensions, self.extension],
            error_context="ProjectState extensions",
        )

    def to_code(self) -> str:
        """Return Python code to recreate this operation."""
        return f"AddExtension(extension={self.extension!r})"


@dataclass
class RemoveExtension(Operation):
    """Remove a PostgreSQL extension after dependents have been dropped."""

    extension: PostgresExtension | str | dict[str, Any]

    def __post_init__(self) -> None:
        """Normalize the extension payload so migrations stay deterministic."""
        self.extension = _extension_from_payload(self.extension)

    async def apply(self, conn, schema_editor) -> None:
        """Drop the extension if it is installed."""
        await schema_editor.drop_extension(conn, name=self.extension.name)

    async def unapply(self, conn, schema_editor) -> None:
        """Recreate the extension."""
        await schema_editor.add_extension(conn, name=self.extension.name)

    async def to_sql(self, conn, schema_editor) -> list[str]:
        """Return SQL to drop the extension."""
        _ = conn
        return [schema_editor.sql_drop_extension(name=self.extension.name)]

    async def to_sql_unapply(self, conn, schema_editor) -> list[str]:
        """Return SQL to recreate the extension."""
        _ = conn
        return [schema_editor.sql_add_extension(name=self.extension.name)]

    def mutate_state(self, state: ProjectState) -> None:
        """Remove the extension requirement from the in-memory state."""
        state.extensions = [
            extension for extension in state.extensions if extension != self.extension
        ]

    def to_code(self) -> str:
        """Return Python code to recreate this operation."""
        return f"RemoveExtension(extension={self.extension!r})"


# ---------------------------------------------------------------------------


def creation_options(fs: FieldState) -> dict[str, Any]:
    """Record the naming convention in new migrations, never infer it on load."""
    options = fs.options
    if fs.field_type in FK_TYPES and fs.db_constraint:
        options["named_fk"] = True
    return options


@dataclass
class CreateModel(Operation):
    """Create a new table with the specified fields."""

    name: str
    db_table: str
    # fields is of the form [(field_name, field_type, options_dict), ...]
    fields: list[tuple[str, str, dict[str, Any]]]

    async def apply(self, conn, schema_editor) -> None:
        """Create the table."""
        await schema_editor.create_model(conn, self.db_table, self.fields)

    async def unapply(self, conn, schema_editor) -> None:
        """Drop the created table."""
        await schema_editor.drop_model(conn, self.db_table)

    async def to_sql(self, conn, schema_editor) -> list[str]:
        """Return SQL to create the table."""
        _ = conn
        return [schema_editor.sql_create_model(self.db_table, self.fields)]

    async def to_sql_unapply(self, conn, schema_editor) -> list[str]:
        """Return SQL to drop the created table."""
        _ = conn
        return [schema_editor.sql_drop_model(self.db_table)]

    @classmethod
    def from_model_state(cls, model_state: ModelState) -> "CreateModel":
        """Set up the CreateModel operation from a ModelState."""
        field_list = list(model_state.field_states.values())

        # Exclude non-schema field types (reverse relations, M2M sentinels, etc.)
        field_list = [fs for fs in field_list if is_schema_field_type(fs.field_type)]

        field_list.sort(key=column_sort_key)

        fields: list[tuple[str, str, dict[str, Any]]] = [
            (fs.name, fs.field_type, compact_opts_for_code(creation_options(fs)))
            for fs in field_list
        ]
        return cls(name=model_state.name, db_table=model_state.db_table, fields=fields)

    def mutate_state(self, state: ProjectState) -> None:
        """Add the model and its fields to the in-memory state."""
        field_states: dict[str, FieldState] = {}
        for fname, ftype, opts in self.fields:
            field_states[_lc(fname)] = FieldState(
                name=fname,
                field_type=ftype,
                **dict(opts),  # shallow copy; values are primitives
            )

        state.model_states[self.name] = ModelState(
            name=self.name,
            db_table=self.db_table or self.name.lower(),
            field_states=field_states,
        )

    def to_code(self) -> str:
        """Return Python code to recreate this operation."""
        safe_fields = [
            (name, ftype, compact_opts_for_code(dict(opts)))
            for (name, ftype, opts) in self.fields
        ]
        return (
            f"CreateModel(name={self.name!r}, "
            f"db_table={self.db_table!r}, "
            f"fields={safe_fields!r})"
        )


# ---------------------------------------------------------------------------


@dataclass
class RenameModel(Operation):
    """Rename a model and its underlying table (if needed).

    This operation updates:
    - the ProjectState key (old model name -> new model name)
    - the ModelState.name
    - the ModelState.db_table
    - FK metadata in other models that points to the renamed table/model
    """

    old_name: str
    new_name: str
    old_db_table: str
    new_db_table: str
    index_renames: list[tuple[str, str]] = field(default_factory=list)
    constraint_renames: list[tuple[str, str]] = field(default_factory=list)

    async def apply(self, conn, schema_editor) -> None:
        """Rename the table (and logically the model)."""
        # If only the model name changed but table stayed the same,
        # this is a no-op in SQL.
        if self.old_db_table != self.new_db_table:
            await schema_editor.rename_model(conn, self.old_db_table, self.new_db_table)
            for old_name, new_name in self.index_renames:
                await schema_editor.rename_index(conn, old_name, new_name)
            for old_name, new_name in self.constraint_renames:
                await schema_editor.rename_constraint(
                    conn,
                    self.new_db_table,
                    old_name,
                    new_name,
                )

    async def unapply(self, conn, schema_editor) -> None:
        """Revert the rename."""
        if self.old_db_table != self.new_db_table:
            for old_name, new_name in reversed(self.constraint_renames):
                await schema_editor.rename_constraint(
                    conn,
                    self.new_db_table,
                    new_name,
                    old_name,
                )
            for old_name, new_name in reversed(self.index_renames):
                await schema_editor.rename_index(conn, new_name, old_name)
            await schema_editor.rename_model(conn, self.new_db_table, self.old_db_table)

    async def to_sql(self, conn, schema_editor) -> list[str]:
        """Return SQL to rename the underlying table, if required."""
        _ = conn
        if self.old_db_table == self.new_db_table:
            return []
        statements = [
            schema_editor.sql_rename_model(self.old_db_table, self.new_db_table),
        ]
        statements.extend(
            schema_editor.sql_rename_index(old_name, new_name)
            for old_name, new_name in self.index_renames
        )
        statements.extend(
            schema_editor.sql_rename_constraint(
                self.new_db_table,
                old_name,
                new_name,
            )
            for old_name, new_name in self.constraint_renames
        )
        return statements

    async def to_sql_unapply(self, conn, schema_editor) -> list[str]:
        """Return SQL to rename the table back, if required."""
        _ = conn
        if self.old_db_table == self.new_db_table:
            return []
        statements = [
            schema_editor.sql_rename_constraint(
                self.new_db_table,
                new_name,
                old_name,
            )
            for old_name, new_name in reversed(self.constraint_renames)
        ]
        statements.extend(
            schema_editor.sql_rename_index(new_name, old_name)
            for old_name, new_name in reversed(self.index_renames)
        )
        statements.append(
            schema_editor.sql_rename_model(self.new_db_table, self.old_db_table),
        )
        return statements

    def mutate_state(self, state: ProjectState) -> None:
        """Update ProjectState to reflect this model + table rename."""
        ms = state.model_states.pop(self.old_name)

        index_names = dict(self.index_renames)
        state.model_states[self.new_name] = ModelState(
            name=self.new_name,
            db_table=self.new_db_table,
            field_states=ms.field_states,
            indexes=[
                replace(index, name=index_names.get(index.name, index.name))
                for index in ms.indexes
            ],
            constraints=list(ms.constraints),
            meta=dict(ms.meta),
        )

        # Rewrite FK metadata across all models.
        for other in state.model_states.values():
            for fs in other.field_states.values():
                if getattr(fs, "related_table", None) == self.old_db_table:
                    fs.related_table = self.new_db_table

                if getattr(fs, "related_model", None) == self.old_name:
                    fs.related_model = self.new_name

    def to_code(self) -> str:
        """Return Python code to recreate this operation."""
        base = (
            f"RenameModel(old_name={self.old_name!r}, new_name={self.new_name!r}, "
            f"old_db_table={self.old_db_table!r}, new_db_table={self.new_db_table!r}"
        )
        if self.index_renames:
            base += f", index_renames={self.index_renames!r}"
        if self.constraint_renames:
            base += f", constraint_renames={self.constraint_renames!r}"
        base += ")"
        return base


# ---------------------------------------------------------------------------


@dataclass
class RemoveModel(Operation):
    """Drop an existing model's table from the database and state."""

    name: str  # logical model name (for state)
    db_table: str  # actual DB table to drop (for DDL)

    async def apply(self, conn, schema_editor) -> None:
        """Drop the table."""
        await schema_editor.drop_model(conn, self.db_table)

    async def unapply(self, conn, schema_editor) -> None:
        """Raise an exception as removing a model is irreversible."""
        _ = conn, schema_editor
        msg = "RemoveModel cannot be reversed"
        raise NotReversibleMigrationError(msg)

    async def to_sql(self, conn, schema_editor) -> list[str]:
        """Return SQL to drop the table."""
        _ = conn
        return [schema_editor.sql_drop_model(self.db_table)]

    async def to_sql_unapply(self, conn, schema_editor) -> list[str]:
        """Refuse rollback SQL rendering for an irreversible model removal."""
        _ = conn, schema_editor
        msg = "RemoveModel cannot be reversed"
        raise NotReversibleMigrationError(msg)

    def mutate_state(self, state: ProjectState) -> None:
        """Remove the model from the in-memory state."""
        state.model_states.pop(self.name, None)

    def to_code(self) -> str:
        """Return Python code to recreate this operation."""
        return f"RemoveModel(name={self.name!r}, db_table={self.db_table!r})"


# ---------------------------------------------------------------------------


@dataclass
class AddField(Operation):
    """Add a new field (column) to an existing model."""

    model_name: str
    db_table: str
    field_name: str
    field_type: str
    options: dict[str, Any]

    async def apply(self, conn, schema_editor) -> None:
        """Add the column to the table."""
        await schema_editor.add_field(
            conn,
            self.db_table,
            self.field_name,
            self.field_type,
            self.options,
        )

    async def unapply(self, conn, schema_editor) -> None:
        """Drop the column that was added."""
        await schema_editor.remove_field(
            conn,
            self.db_table,
            self.field_name,
            db_column=self.options.get("db_column"),
        )

    async def to_sql(self, conn, schema_editor) -> list[str]:
        """Return SQL to add the column."""
        _ = conn
        return [
            schema_editor.sql_add_field(
                self.db_table,
                self.field_name,
                self.field_type,
                self.options,
            ),
        ]

    async def to_sql_unapply(self, conn, schema_editor) -> list[str]:
        """Return SQL to drop the added column."""
        _ = conn
        return [
            schema_editor.sql_remove_field(
                self.db_table,
                self.field_name,
                db_column=self.options.get("db_column"),
            ),
        ]

    def mutate_state(self, state: ProjectState) -> None:
        """Add/define the field in the in-memory state."""
        model = state.model_states[self.model_name]
        model.field_states[_lc(self.field_name)] = FieldState(
            name=self.field_name,
            field_type=self.field_type,
            **dict(self.options),
        )

    def to_code(self) -> str:
        """Return Python code to recreate this operation."""
        opts = compact_opts_for_code(dict(self.options))
        return (
            f"AddField(model_name={self.model_name!r}, "
            f"db_table={self.db_table!r}, "
            f"field_name={self.field_name!r}, "
            f"field_type={self.field_type!r}, "
            f"options={opts!r})"
        )


# ---------------------------------------------------------------------------


@dataclass
class RemoveField(Operation):
    """Remove a field (column) from an existing model."""

    model_name: str
    db_table: str
    field_name: str
    db_column: str | None = None

    async def apply(self, conn, schema_editor) -> None:
        """Drop the column from the table."""
        await schema_editor.remove_field(
            conn,
            self.db_table,
            self.field_name,
            db_column=self.db_column,
        )

    async def unapply(self, conn, schema_editor) -> None:
        """Raise an exception as this is irreversible."""
        _ = conn, schema_editor
        msg = "RemoveField cannot be reversed."
        raise NotReversibleMigrationError(msg)

    async def to_sql(self, conn, schema_editor) -> list[str]:
        """Return SQL to drop the column."""
        _ = conn
        return [
            schema_editor.sql_remove_field(
                self.db_table,
                self.field_name,
                db_column=self.db_column,
            ),
        ]

    async def to_sql_unapply(self, conn, schema_editor) -> list[str]:
        """Refuse rollback SQL rendering for an irreversible field removal."""
        _ = conn, schema_editor
        msg = "RemoveField cannot be reversed."
        raise NotReversibleMigrationError(msg)

    def mutate_state(self, state: ProjectState) -> None:
        """Remove the field from the in-memory state."""
        model = state.model_states[self.model_name]
        model.field_states.pop(_lc(self.field_name), None)

    def to_code(self) -> str:
        """Return Python code to recreate this operation."""
        base = (
            f"RemoveField(model_name={self.model_name!r}, "
            f"db_table={self.db_table!r}, "
            f"field_name={self.field_name!r}"
        )
        if self.db_column is not None:
            base += f", db_column={self.db_column!r}"
        base += ")"
        return base


# ---------------------------------------------------------------------------


@dataclass
class AlterField(Operation):
    """Modify an existing field by changing type/constraints/default and/or renaming."""

    model_name: str
    db_table: str
    field_name: str
    old_options: dict[str, Any]
    new_options: dict[str, Any]
    new_name: str | None = None  # if set, treat as rename + alter
    explicit: bool = False  # physical context independent of SQL default policy

    async def apply(self, conn, schema_editor) -> None:
        """Apply the alterations (and optional rename) to the column."""
        await schema_editor.alter_field(
            conn,
            self.db_table,
            self.field_name,
            self.old_options,
            self.new_options,
            new_name=self.new_name,
            explicit=self.explicit,
        )

    async def unapply(self, conn, schema_editor) -> None:
        """Revert the alterations (and optional rename) on the column."""
        _raise_if_reverse_type_change_unsupported(self.old_options, self.new_options)
        await schema_editor.alter_field(
            conn,
            self.db_table,
            self.new_name or self.field_name,
            self.new_options,
            self.old_options,
            new_name=self.field_name if self.new_name else None,
            explicit=self.explicit,
        )

    async def to_sql(self, conn, schema_editor) -> list[str]:
        """Return SQL statements to alter (and optionally rename) the column."""
        _ = conn
        return schema_editor.sql_alter_field(
            self.db_table,
            self.field_name,
            self.old_options,
            self.new_options,
            new_name=self.new_name,
            explicit=self.explicit,
        )

    async def to_sql_unapply(self, conn, schema_editor) -> list[str]:
        """Return SQL to reverse the column alterations."""
        _ = conn
        _raise_if_reverse_type_change_unsupported(self.old_options, self.new_options)
        return schema_editor.sql_alter_field(
            self.db_table,
            self.new_name or self.field_name,
            self.new_options,
            self.old_options,
            new_name=self.field_name if self.new_name else None,
            explicit=self.explicit,
        )

    def mutate_state(self, state: ProjectState) -> None:
        """Update the field's state with new options and handle rename."""
        model = state.model_states[self.model_name]

        src_key = _lc(self.field_name)
        dst_name = self.new_name or self.field_name
        dst_key = _lc(dst_name)

        prev = model.field_states.get(src_key)

        # Determine final field_type: prefer explicit type, then previous,
        #   then old_options, then a safe default.
        new_type = (
            self.new_options.get("type")
            or (prev.field_type if prev else None)
            or self.old_options.get("type")
            or "TextField"
        )

        # Merge new options into the prior state so partial AlterField payloads
        # don't erase previously-known attributes; otherwise we lose flags like
        # primary_key/max_length and makemigrations keeps re-emitting changes.
        base_opts = (
            dict(prev.options)
            if prev
            else {k: v for k, v in self.old_options.items() if k != "type"}
        )
        for key, value in self.new_options.items():
            if key == "type":
                continue
            base_opts[key] = value

        # Prune using the destination type, not the source type.
        base_opts = _prune_options_for_field_type(new_type, base_opts)

        new_fs = FieldState(
            name=dst_name,
            field_type=new_type,
            **base_opts,
        )

        if self.new_name and src_key in model.field_states:
            model.field_states.pop(src_key)

        model.field_states[dst_key] = new_fs

    def to_code(self) -> str:
        """Return Python code to recreate this operation."""
        old_opts = _normalize_type_key_for_code(
            _sanitize_options_for_code(dict(self.old_options)),
        )
        new_opts = _normalize_type_key_for_code(
            _sanitize_options_for_code(dict(self.new_options)),
        )

        old_changed, new_changed = _changed_only(old_opts, new_opts)
        old_changed["type"] = old_opts["type"]
        new_changed["type"] = new_opts["type"]
        old_changed, new_changed = _preserve_fk_metadata_for_on_delete_change(
            old_opts,
            new_opts,
            old_changed,
            new_changed,
        )

        # New-format alters carry unchanged physical context required for SQL
        # and reverse execution. Legacy operations keep their compact format.
        modern = self.explicit or uses_explicit_field_options(old_opts, new_opts)
        if modern:
            old_changed, new_changed = _preserve_alter_context(
                old_opts,
                new_opts,
                old_changed,
                new_changed,
                new_name=self.new_name,
            )

        # Never compact away 'type' (and keep max_length if CharField)
        def _compact(d: dict) -> dict:
            """Compact options while preserving required type metadata."""
            keep = {"type"}
            if d.get("type") == "CharField":
                keep.add("max_length")
            return {k: v for k, v in d.items() if (v is not None) or (k in keep)}

        if not modern:
            old_changed = _compact(old_changed)
            new_changed = _compact(new_changed)
        base = (
            f"AlterField(model_name={self.model_name!r}, "
            f"db_table={self.db_table!r}, "
            f"field_name={self.field_name!r}, "
            f"old_options={old_changed!r}, "
            f"new_options={new_changed!r}"
        )
        if self.new_name:
            base += f", new_name={self.new_name!r}"
        if self.explicit:
            base += ", explicit=True"
        base += ")"
        return base


# ---------------------------------------------------------------------------


@dataclass
class RenameField(Operation):
    """Rename a field (column) on an existing model."""

    model_name: str
    db_table: str
    old_name: str
    new_name: str
    old_db_column: str | None = None
    new_db_column: str | None = None

    async def apply(self, conn, schema_editor) -> None:
        """Rename the column on the table."""
        await schema_editor.rename_field(
            conn,
            self.db_table,
            self.old_name,
            self.new_name,
            old_db_column=self.old_db_column,
            new_db_column=self.new_db_column,
        )

    async def unapply(self, conn, schema_editor) -> None:
        """Revert the rename on the table."""
        await schema_editor.rename_field(
            conn,
            self.db_table,
            self.new_name,
            self.old_name,
            old_db_column=self.new_db_column,
            new_db_column=self.old_db_column,
        )

    async def to_sql(self, conn, schema_editor) -> list[str]:
        """Return SQL to rename the column."""
        _ = conn
        return [
            schema_editor.sql_rename_field(
                self.db_table,
                self.old_name,
                self.new_name,
                old_db_column=self.old_db_column,
                new_db_column=self.new_db_column,
            ),
        ]

    async def to_sql_unapply(self, conn, schema_editor) -> list[str]:
        """Return SQL to rename the column back."""
        _ = conn
        return [
            schema_editor.sql_rename_field(
                self.db_table,
                self.new_name,
                self.old_name,
                old_db_column=self.new_db_column,
                new_db_column=self.old_db_column,
            ),
        ]

    def mutate_state(self, state: ProjectState) -> None:
        """Rename the field inside the in-memory state."""
        model = state.model_states[self.model_name]
        old_key = _lc(self.old_name)
        fs = model.field_states.pop(old_key)
        new_key = _lc(self.new_name)
        new_options = dict(fs.options)
        if self.new_db_column is not None:
            new_options["db_column"] = self.new_db_column
        elif (
            self.old_db_column is not None
            and new_options.get("db_column") == self.old_db_column
        ):
            # We clear the override when the rename returns to the field's default
            # physical column name, otherwise replay keeps diffing forever.
            new_options.pop("db_column", None)
        model.field_states[new_key] = FieldState(
            name=self.new_name,
            field_type=fs.field_type,
            **new_options,
        )

    def to_code(self) -> str:
        """Return Python code to recreate this operation."""
        base = (
            f"RenameField(model_name={self.model_name!r}, "
            f"db_table={self.db_table!r}, old_name={self.old_name!r}, "
            f"new_name={self.new_name!r}"
        )
        if self.old_db_column is not None:
            base += f", old_db_column={self.old_db_column!r}"
        if self.new_db_column is not None:
            base += f", new_db_column={self.new_db_column!r}"
        base += ")"
        return base


@dataclass
class CreateIndex(Operation):
    """Create an index on one or more columns."""

    model_name: str
    db_table: str
    columns: tuple[str, ...]
    unique: bool = False
    name: str | None = None

    def __post_init__(self) -> None:
        if self.name is None:
            self.name = default_index_name(
                self.db_table,
                self.columns,
                unique=self.unique,
            )

    async def apply(self, conn, schema_editor) -> None:
        """Create the index."""
        await schema_editor.create_index(
            conn,
            db_table=self.db_table,
            name=self.name,
            columns=self.columns,
            unique=self.unique,
        )

    async def unapply(self, conn, schema_editor) -> None:
        """Drop the created index."""
        await schema_editor.drop_index(conn, name=self.name)

    async def to_sql(self, conn, schema_editor) -> list[str]:
        """Return SQL to create the index."""
        _ = conn
        return [
            schema_editor.sql_create_index(
                db_table=self.db_table,
                name=self.name,
                columns=self.columns,
                unique=self.unique,
            ),
        ]

    async def to_sql_unapply(self, conn, schema_editor) -> list[str]:
        """Return SQL to drop the created index."""
        _ = conn
        return [schema_editor.sql_drop_index(name=self.name)]

    def mutate_state(self, state: ProjectState) -> None:
        """Track index metadata in the in-memory state."""
        model = state.model_states[self.model_name]
        index = IndexState(
            columns=tuple(self.columns),
            name=self.name,
            unique=self.unique,
        )
        if index not in model.indexes:
            model.indexes.append(index)

    def to_code(self) -> str:
        """Return Python code to recreate this operation."""
        args = (
            f"model_name={self.model_name!r}, "
            f"db_table={self.db_table!r}, "
            f"columns={tuple(self.columns)!r}"
        )
        if self.unique:
            args += ", unique=True"
        if self.name:
            args += f", name={self.name!r}"
        return f"CreateIndex({args})"


@dataclass
class RemoveIndex(Operation):
    """Drop an index created on a model."""

    model_name: str
    db_table: str
    name: str
    columns: tuple[str, ...] | None = None
    unique: bool = False

    async def apply(self, conn, schema_editor) -> None:
        """Drop the index."""
        await schema_editor.drop_index(conn, name=self.name)

    async def unapply(self, conn, schema_editor) -> None:
        """Recreate the index."""
        if self.columns is None:
            msg = "Cannot recreate index without columns."
            raise NotReversibleMigrationError(msg)
        await schema_editor.create_index(
            conn,
            db_table=self.db_table,
            name=self.name,
            columns=self.columns,
            unique=self.unique,
        )

    async def to_sql(self, conn, schema_editor) -> list[str]:
        """Return SQL to drop the index."""
        _ = conn
        return [schema_editor.sql_drop_index(name=self.name)]

    async def to_sql_unapply(self, conn, schema_editor) -> list[str]:
        """Return SQL to recreate the removed index."""
        _ = conn
        if self.columns is None:
            msg = "Cannot recreate index without columns."
            raise NotReversibleMigrationError(msg)
        return [
            schema_editor.sql_create_index(
                db_table=self.db_table,
                name=self.name,
                columns=self.columns,
                unique=self.unique,
            ),
        ]

    def mutate_state(self, state: ProjectState) -> None:
        """Remove index metadata from the in-memory state."""
        model = state.model_states[self.model_name]
        # DROP INDEX targets a name. Two named indexes can have identical
        # columns, so removing by shape as well would erase a surviving index.
        model.indexes = [
            index
            for index in model.indexes
            if (
                index.name
                or default_index_name(
                    self.db_table,
                    index.columns,
                    unique=index.unique,
                )
            )
            != self.name
        ]

    def to_code(self) -> str:
        """Return Python code to recreate this operation."""
        args = (
            f"model_name={self.model_name!r}, "
            f"db_table={self.db_table!r}, "
            f"name={self.name!r}"
        )
        if self.columns:
            args += f", columns={tuple(self.columns)!r}"
        if self.unique:
            args += ", unique=True"
        return f"RemoveIndex({args})"


@dataclass
class AddConstraint(Operation):
    """Add a model-level constraint to an existing table."""

    model_name: str
    db_table: str
    constraint: ConstraintState | dict[str, Any]
    name: str | None = None
    field_column_map: dict[str, str] = field(default_factory=dict)
    fk_fields: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        """Normalize constraint rendering hints into a stable payload."""
        self.constraint = _constraint_from_payload(self.constraint)
        if self.name is None:
            self.name = constraint_db_name(self.db_table, self.constraint)
        self.field_column_map = {
            str(key).lower(): str(value) for key, value in self.field_column_map.items()
        }
        self.fk_fields = _normalize_field_name_hints(self.fk_fields)

    async def apply(self, conn, schema_editor) -> None:
        """Create the constraint on the table."""
        await schema_editor.add_constraint(
            conn,
            db_table=self.db_table,
            constraint=self.constraint,
            field_column_map=self.field_column_map or None,
            fk_fields=self.fk_fields or None,
        )

    async def unapply(self, conn, schema_editor) -> None:
        """Drop the name used by CREATE, even in old files with a stale name hint."""
        await schema_editor.drop_constraint(
            conn,
            db_table=self.db_table,
            name=constraint_db_name(self.db_table, self.constraint),
        )

    async def to_sql(self, conn, schema_editor) -> list[str]:
        """Return SQL to create the constraint."""
        _ = conn
        return [
            schema_editor.sql_add_constraint(
                db_table=self.db_table,
                constraint=self.constraint,
                field_column_map=self.field_column_map or None,
                fk_fields=self.fk_fields or None,
            ),
        ]

    async def to_sql_unapply(self, conn, schema_editor) -> list[str]:
        """Return SQL to drop the created constraint."""
        _ = conn
        return [
            schema_editor.sql_drop_constraint(
                db_table=self.db_table,
                name=constraint_db_name(self.db_table, self.constraint),
            ),
        ]

    def mutate_state(self, state: ProjectState) -> None:
        """Track the constraint metadata in the in-memory state."""
        model = state.model_states[self.model_name]
        if self.constraint not in model.constraints:
            model.constraints.append(self.constraint)

    def to_code(self) -> str:
        """Return Python code to recreate this operation."""
        base = (
            f"AddConstraint(model_name={self.model_name!r}, "
            f"db_table={self.db_table!r}, "
            f"constraint={self.constraint.to_code()}, "
            f"name={self.name!r}"
        )
        if self.field_column_map:
            base += f", field_column_map={self.field_column_map!r}"
        if self.fk_fields:
            base += f", fk_fields={self.fk_fields!r}"
        base += ")"
        return base


@dataclass
class RemoveConstraint(Operation):
    """Drop a model-level constraint from an existing table."""

    model_name: str
    db_table: str
    constraint: ConstraintState | dict[str, Any]
    name: str | None = None
    field_column_map: dict[str, str] = field(default_factory=dict)
    fk_fields: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        """Normalize constraint rendering hints into a stable payload."""
        self.constraint = _constraint_from_payload(self.constraint)
        if self.name is None:
            self.name = constraint_db_name(self.db_table, self.constraint)
        self.field_column_map = {
            str(key).lower(): str(value) for key, value in self.field_column_map.items()
        }
        self.fk_fields = _normalize_field_name_hints(self.fk_fields)

    async def apply(self, conn, schema_editor) -> None:
        """Drop the constraint."""
        await schema_editor.drop_constraint(
            conn,
            db_table=self.db_table,
            name=self.name,
        )

    async def unapply(self, conn, schema_editor) -> None:
        """Restore the old name before a preceding table rename is reversed."""
        await schema_editor.add_constraint(
            conn,
            db_table=self.db_table,
            constraint=replace(self.constraint, name=self.name),
            field_column_map=self.field_column_map or None,
            fk_fields=self.fk_fields or None,
        )

    async def to_sql(self, conn, schema_editor) -> list[str]:
        """Return SQL to drop the constraint."""
        _ = conn
        return [
            schema_editor.sql_drop_constraint(
                db_table=self.db_table,
                name=self.name,
            ),
        ]

    async def to_sql_unapply(self, conn, schema_editor) -> list[str]:
        """Return SQL to recreate the removed constraint."""
        _ = conn
        return [
            schema_editor.sql_add_constraint(
                db_table=self.db_table,
                constraint=replace(self.constraint, name=self.name),
                field_column_map=self.field_column_map or None,
                fk_fields=self.fk_fields or None,
            ),
        ]

    def mutate_state(self, state: ProjectState) -> None:
        """Remove constraint metadata from the in-memory state."""
        model = state.model_states[self.model_name]
        model.constraints = [
            constraint
            for constraint in model.constraints
            if constraint != self.constraint
        ]

    def to_code(self) -> str:
        """Return Python code to recreate this operation."""
        base = (
            f"RemoveConstraint(model_name={self.model_name!r}, "
            f"db_table={self.db_table!r}, "
            f"constraint={self.constraint.to_code()}, "
            f"name={self.name!r}"
        )
        if self.field_column_map:
            base += f", field_column_map={self.field_column_map!r}"
        if self.fk_fields:
            base += f", fk_fields={self.fk_fields!r}"
        base += ")"
        return base


@dataclass
class RenameConstraint(Operation):
    """Update a constraint's name or logical references without rebuilding it.

    Equal SQL names mean that only the historical definition changes. Asking
    PostgreSQL to rename a constraint to itself can cause a name collision.
    """

    model_name: str
    db_table: str
    old_name: str
    new_name: str
    old_constraint: ConstraintState | dict[str, Any]
    new_constraint: ConstraintState | dict[str, Any]

    def __post_init__(self) -> None:
        self.old_constraint = _constraint_from_payload(self.old_constraint)
        self.new_constraint = _constraint_from_payload(self.new_constraint)

    async def apply(self, conn, schema_editor) -> None:
        """Rename the constraint on the table."""
        if self.old_name == self.new_name:
            return
        await schema_editor.rename_constraint(
            conn,
            db_table=self.db_table,
            old_name=self.old_name,
            new_name=self.new_name,
        )

    async def unapply(self, conn, schema_editor) -> None:
        """Undo the constraint rename."""
        if self.old_name == self.new_name:
            return
        await schema_editor.rename_constraint(
            conn,
            db_table=self.db_table,
            old_name=self.new_name,
            new_name=self.old_name,
        )

    async def to_sql(self, conn, schema_editor) -> list[str]:
        """Return SQL to rename the constraint."""
        _ = conn
        if self.old_name == self.new_name:
            return []
        return [
            schema_editor.sql_rename_constraint(
                db_table=self.db_table,
                old_name=self.old_name,
                new_name=self.new_name,
            ),
        ]

    async def to_sql_unapply(self, conn, schema_editor) -> list[str]:
        """Return SQL to rename the constraint back."""
        _ = conn
        if self.old_name == self.new_name:
            return []
        return [
            schema_editor.sql_rename_constraint(
                db_table=self.db_table,
                old_name=self.new_name,
                new_name=self.old_name,
            ),
        ]

    def mutate_state(self, state: ProjectState) -> None:
        """Update the in-memory state to reflect the renamed constraint."""
        model = state.model_states[self.model_name]
        updated: list[ConstraintState] = []
        replaced = False
        for constraint in model.constraints:
            if constraint == self.old_constraint and not replaced:
                updated.append(self.new_constraint)
                replaced = True
            else:
                updated.append(constraint)
        if not replaced:
            updated.append(self.new_constraint)
        model.constraints = updated

    def to_code(self) -> str:
        """Return Python code to recreate this operation."""
        return (
            f"RenameConstraint(model_name={self.model_name!r}, "
            f"db_table={self.db_table!r}, "
            f"old_name={self.old_name!r}, "
            f"new_name={self.new_name!r}, "
            f"old_constraint={self.old_constraint.to_code()}, "
            f"new_constraint={self.new_constraint.to_code()})"
        )


@dataclass
class CreateManyToMany(Operation):
    """Record a relation and create its implicit table if March owns it."""

    relationship: dict[str, Any]
    adopt_existing: bool = False

    async def apply(self, conn, schema_editor) -> None:
        """Execute the forward association-table statements."""
        statements = await self.to_sql(conn, schema_editor)
        await schema_editor.execute_statements(conn, statements)

    async def unapply(self, conn, schema_editor) -> None:
        """Execute the reverse association-table statements."""
        statements = await self.to_sql_unapply(conn, schema_editor)
        await schema_editor.execute_statements(conn, statements)

    async def to_sql(self, conn, schema_editor) -> list[str]:
        """Render the forward SQL for this relationship."""
        _ = conn
        relation = ManyToManyState.from_dict(self.relationship)
        if not relation.managed:
            return []
        if self.adopt_existing:
            return [schema_editor.sql_assert_many_to_many_exists(relation)]
        statements = [
            schema_editor.sql_create_model(relation.through, relation.columns()),
        ]
        if relation.unique:
            statements.append(
                schema_editor.sql_create_index(
                    relation.through,
                    default_index_name(
                        relation.through,
                        (relation.backward_key, relation.forward_key),
                        unique=True,
                    ),
                    (relation.backward_key, relation.forward_key),
                    unique=True,
                ),
            )
        return statements

    async def to_sql_unapply(self, conn, schema_editor) -> list[str]:
        """Render reverse SQL or raise for irreversible changes."""
        _ = conn, schema_editor
        relation = ManyToManyState.from_dict(self.relationship)
        if not relation.managed or self.adopt_existing:
            return []
        return [schema_editor.sql_drop_model(relation.through)]

    def mutate_state(self, state: ProjectState) -> None:
        """Update the tracked relationship state."""
        relation = ManyToManyState.from_dict(self.relationship)
        # An adopted table may have PostgreSQL-assigned or custom names.
        if self.adopt_existing:
            relation = replace(relation, named_fk=False)
        state.many_to_many[relation.key] = relation

    def to_code(self) -> str:
        """Render the operation as replayable migration code."""
        return (
            f"CreateManyToMany(relationship={self.relationship!r}, "
            f"adopt_existing={self.adopt_existing!r})"
        )


@dataclass
class RemoveManyToMany(Operation):
    """Remove a relationship and its owned table (if implicit)."""

    relationship: dict[str, Any]

    async def apply(self, conn, schema_editor) -> None:
        """Execute the forward association-table statements."""
        statements = await self.to_sql(conn, schema_editor)
        await schema_editor.execute_statements(conn, statements)

    async def unapply(self, conn, schema_editor) -> None:
        """Refuse to recreate a discarded implicit association table."""
        await self.to_sql_unapply(conn, schema_editor)

    async def to_sql(self, conn, schema_editor) -> list[str]:
        """Render the forward SQL for this relationship."""
        _ = conn
        relation = ManyToManyState.from_dict(self.relationship)
        return (
            [schema_editor.sql_drop_model(relation.through)] if relation.managed else []
        )

    async def to_sql_unapply(self, conn, schema_editor) -> list[str]:
        """Render reverse SQL or raise for irreversible changes."""
        _ = conn, schema_editor
        if self.relationship.get("managed", True):
            msg = "Removing an implicit many-to-many table discards association data."
            raise NotReversibleMigrationError(msg)
        return []

    def mutate_state(self, state: ProjectState) -> None:
        """Update the tracked relationship state."""
        relation = ManyToManyState.from_dict(self.relationship)
        state.many_to_many.pop(relation.key)

    def to_code(self) -> str:
        """Render the operation as replayable migration code."""
        return f"RemoveManyToMany(relationship={self.relationship!r})"


@dataclass
class AlterManyToMany(Operation):
    """Change a through table or relation metadata while retaining its rows."""

    old_relationship: dict[str, Any]
    new_relationship: dict[str, Any]

    async def apply(self, conn, schema_editor) -> None:
        """Execute the forward association-table statements."""
        statements = await self.to_sql(conn, schema_editor)
        await schema_editor.execute_statements(conn, statements)

    async def unapply(self, conn, schema_editor) -> None:
        """Execute the reverse association-table statements."""
        statements = await self.to_sql_unapply(conn, schema_editor)
        await schema_editor.execute_statements(conn, statements)

    async def to_sql(self, conn, schema_editor) -> list[str]:
        """Render the forward SQL for this relationship."""
        _ = conn
        return schema_editor.sql_alter_many_to_many(
            ManyToManyState.from_dict(self.old_relationship),
            ManyToManyState.from_dict(self.new_relationship),
        )

    async def to_sql_unapply(self, conn, schema_editor) -> list[str]:
        """Render reverse SQL or raise for irreversible changes."""
        _ = conn, schema_editor
        return schema_editor.sql_alter_many_to_many(
            ManyToManyState.from_dict(self.new_relationship),
            ManyToManyState.from_dict(self.old_relationship),
        )

    def mutate_state(self, state: ProjectState) -> None:
        """Update the tracked relationship state."""
        old = ManyToManyState.from_dict(self.old_relationship)
        new = ManyToManyState.from_dict(self.new_relationship)
        state.many_to_many.pop(old.key)
        state.many_to_many[new.key] = new

    def to_code(self) -> str:
        """Render the operation as replayable migration code."""
        return (
            f"AlterManyToMany(old_relationship={self.old_relationship!r}, "
            f"new_relationship={self.new_relationship!r})"
        )


@dataclass
class RunPython(Operation):
    """Execute arbitrary Python code during a migration (data-only).

    The callable signature is:

        async def forwards(conn, schema_editor): ...
        async def forwards(apps): ...
        async def forwards(conn, schema_editor, apps): ...

    or a synchronous function with the same arguments. `apps` exposes
    schema-accurate historical models when the migration executor provides
    migration state; otherwise it is ``None``.
    """

    func: Callable[[Any, Any], Awaitable[None] | None]
    reverse_func: Callable[[Any, Any], Awaitable[None] | None] | None = None

    @staticmethod
    def _invoke_runpython_callable(
        func: Callable,
        conn: Any,
        schema_editor: Any,
        apps: Any = None,
    ) -> Any:
        """Invoke a RunPython callable with supported positional signatures."""
        try:
            sig = inspect.signature(func)
        except (TypeError, ValueError):
            return func(conn, schema_editor, apps)

        params = list(sig.parameters.values())
        if any(p.kind == p.VAR_POSITIONAL for p in params):
            return func(conn, schema_editor)

        positional = [
            p for p in params if p.kind in (p.POSITIONAL_ONLY, p.POSITIONAL_OR_KEYWORD)
        ]
        if not positional:
            return func()
        if len(positional) == 1:
            return func(apps)
        if len(positional) == 2:  # noqa: PLR2004
            return func(conn, schema_editor)
        if len(positional) >= 3:  # noqa: PLR2004
            return func(conn, schema_editor, apps)

        msg = (
            "RunPython callable must accept 0, 1, 2, or 3 positional arguments "
            "for (), (apps), (conn, schema_editor), or "
            "(conn, schema_editor, apps)."
        )
        raise TypeError(msg)

    async def apply(self, conn, schema_editor, *, apps=None) -> None:
        """Run the forwards callable (sync or async)."""
        result = self._invoke_runpython_callable(
            self.func,
            conn,
            schema_editor,
            apps,
        )
        if inspect.isawaitable(result):
            await result

    async def unapply(self, conn, schema_editor, *, apps=None) -> None:
        """Run the reverse callable if provided, else refuse to reverse."""
        if self.reverse_func is None:
            msg = "RunPython operation has no reverse callable"
            raise NotReversibleMigrationError(msg)

        result = self._invoke_runpython_callable(
            self.reverse_func,
            conn,
            schema_editor,
            apps,
        )
        if inspect.isawaitable(result):
            await result

    def mutate_state(self, state: ProjectState) -> None:
        """Do nothing as schema state is unchanged."""
        _ = state  # no-op

    async def to_sql(self, conn, schema_editor) -> list[str]:
        """RunPython is a data-only operation, so it emits no SQL."""
        _ = conn, schema_editor
        return []

    async def to_sql_unapply(self, conn, schema_editor) -> list[str]:
        """Return a comment stub instead of executing reverse Python code."""
        _ = conn, schema_editor
        if self.reverse_func is None:
            msg = "RunPython operation has no reverse callable"
            raise NotReversibleMigrationError(msg)
        return ["-- No SQL preview for RunPython reverse callable"]

    def to_code(self) -> str:
        """Return a best-effort code repr for this operation.

        In practice, hand-written migrations will usually write
        `RunPython(forwards)` directly, so this is mostly for debugging.
        """
        fn_name = getattr(self.func, "__name__", repr(self.func))
        if self.reverse_func:
            rev_name = getattr(self.reverse_func, "__name__", repr(self.reverse_func))
            return f"RunPython({fn_name}, reverse_func={rev_name})"
        return f"RunPython({fn_name})"
