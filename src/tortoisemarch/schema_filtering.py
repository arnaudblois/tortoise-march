"""Rules shared by extraction, change detection, code generation and SQL replay."""

from enum import Enum
from math import isfinite
from typing import Any

from tortoisemarch.exceptions import InvalidMigrationError
from tortoisemarch.model_state import FieldState

FK_TYPES = {"ForeignKeyFieldInstance", "OneToOneFieldInstance"}

NON_SCHEMA_FIELD_TYPES: set[str] = {
    # Reverse relations (never stored in DB)
    "BackwardFKRelation",
    "BackwardOneToOneRelation",
    "BackwardManyToManyRelation",
    # Many-to-many fields imply a separate through table
    "ManyToManyFieldInstance",
    "ManyToManyRelation",
}


# PostgreSQL can widen integer columns without losing information. Use the
# same ordering when suggesting renames, validating forward and reverse changes
# and emitting SQL so a change cannot be accepted and silently skipped later.
INTEGER_RANK = {"SmallIntField": 0, "IntField": 1, "BigIntField": 2}


def supports_type_change(old: str | None, new: str | None) -> bool:
    """Return whether March can migrate between two known column types."""
    if not old or not new:
        return False
    if old == new:
        return True
    if old in INTEGER_RANK and new in INTEGER_RANK:
        return INTEGER_RANK[new] > INTEGER_RANK[old]
    return old == "CharField" and new == "TextField"


def uses_explicit_field_options(*options: dict[str, Any]) -> bool:
    """Distinguish new alterations from the sparse payloads written by 0.1.0.

    Older migrations may supply a column override on just one side of an
    alter. Only the explicit format can treat its absence as a rename back
    to the default column. Code generation and replay must agree on this.
    """
    return any(
        opts.get("db_default") is not None
        or opts.get("generated") is not None
        or opts.get("db_constraint") is False
        or opts.get("referenced_column") is not None
        for opts in options
    )


def normalize_on_delete(value: str | None) -> str | None:
    """Give ORM enum values and migration strings the same SQL spelling."""
    if not value:
        return None
    action = str(value).upper().replace("_", " ")
    return "NO ACTION" if action == "DO NOTHING" else action


def _value_for_migration_code(v: Any) -> Any:
    """Return a Python-literal-safe representation of a migration value.

    Normalises enums, recursively sanitises containers, and rejects values
    that cannot be represented deterministically in generated code.
    """
    if isinstance(v, Enum):
        return _value_for_migration_code(v.value)

    if isinstance(v, float) and not isfinite(v):
        # repr(float("nan")) is a bare name, which fails on migration import.
        msg = f"Non-finite migration value: {v!r}"
        raise InvalidMigrationError(msg)

    if v is None or isinstance(v, (bool, int, float, str)):
        return v

    if isinstance(v, (list, tuple)):
        out = [_value_for_migration_code(x) for x in v]
        return type(v)(out)

    if isinstance(v, dict):
        return {
            _value_for_migration_code(k): _value_for_migration_code(val)
            for k, val in v.items()
        }

    msg = (
        "Unsupported migration value for code generation: "
        f"{v!r} (type={type(v).__name__})."
    )
    raise InvalidMigrationError(msg)


def compact_opts_for_code(opts: dict[str, Any]) -> dict[str, Any]:
    """Remove non-meaningful options to keep migrations readable."""
    out: dict[str, Any] = {}
    # Drop redundant unique/index when primary key is set.
    if opts.get("primary_key"):
        opts = {k: v for k, v in opts.items() if k not in {"unique", "index"}}
    for k, v in opts.items():
        if v is None:
            continue
        if k == "db_constraint" and v is True:
            continue
        if v is False and k not in {"default", "generated", "db_constraint"}:
            continue
        if v in ({}, [], ()) and k != "default":
            continue
        out[k] = _value_for_migration_code(v)
    return out


def is_schema_field_type(field_type: str) -> bool:
    """Return True if the field type represents a physical schema column."""
    return field_type not in NON_SCHEMA_FIELD_TYPES


def column_sort_key(fs: FieldState) -> tuple[int, int, str]:  # noqa: PLR0911
    """Return a stable, human-friendly sort key for CreateModel column ordering."""
    col = (fs.db_column or fs.name).lower()

    if fs.primary_key:
        return (0, 0, col)

    # Timestamps: created -> updated -> deleted
    if fs.name == "created_at":
        return (1, 0, col)
    if fs.name == "updated_at":
        return (1, 1, col)
    if fs.name == "deleted_at":
        return (1, 2, col)

    # Audit actors: creator -> updater -> deleter
    if fs.name in {"creator", "created_by"}:
        return (2, 0, col)
    if fs.name in {"updater", "updated_by"}:
        return (2, 1, col)
    if fs.name in {"deleter", "deleted_by"}:
        return (2, 2, col)

    if fs.field_type in FK_TYPES:
        return (4, 0, col)

    return (3, 0, col)
