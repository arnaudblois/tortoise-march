"""Stable representations of ORM database defaults in migration options."""

import json
from datetime import date, datetime, time
from decimal import Decimal
from enum import Enum
from math import isfinite
from typing import Any
from uuid import UUID

from tortoise.fields import JSONField
from tortoise.fields.db_defaults import SqlDefault

from tortoisemarch.exceptions import InvalidMigrationError


def needs_temporary_default(options: dict[str, Any]) -> bool:
    """Decide when ADD COLUMN can backfill existing rows with a Python literal.

    A persistent database default takes priority. Nullable additions leave old
    rows NULL, and Python factories cannot run once per row inside a SQL DEFAULT.
    """
    return (
        options.get("db_default") == {"kind": "none"}
        and not options.get("null")
        and isinstance(options.get("default"), (bool, int, float, str))
        and options["default"] != "python_callable"
    )


def _serialize_json_default(value: Any) -> str:
    """Encode a JSON default in a deterministic form suitable for SQL."""
    try:
        if isinstance(value, (str, bytes)):
            value = json.loads(value)
        return json.dumps(value, sort_keys=True, allow_nan=False)
    except (ValueError, TypeError) as error:
        msg = f"Unsupported JSON database default: {value!r}"
        raise InvalidMigrationError(msg) from error


def extract_db_default(field: Any) -> dict[str, Any]:
    """Capture the PostgreSQL expression or literal without retaining ORM objects."""
    if not field.has_db_default():
        return {"kind": "none"}
    value = field.db_default
    if isinstance(value, SqlDefault):
        return {"kind": "sql", "value": value.get_sql(dialect="postgres")}
    if isinstance(value, Enum):
        value = value.value
    if isinstance(field, JSONField) and value is not None:
        # JSON defaults use a SQL string containing the canonical JSON payload.
        return {"kind": "json", "value": _serialize_json_default(value)}
    for value_type, kind in ((datetime, "datetime"), (date, "date"), (time, "time")):
        if isinstance(value, value_type):
            return {"kind": kind, "value": value.isoformat()}
    if isinstance(value, UUID) or (isinstance(value, Decimal) and value.is_finite()):
        kind = "uuid" if isinstance(value, UUID) else "decimal"
        return {"kind": kind, "value": str(value)}
    if (
        value is None
        or isinstance(value, (bool, int, str))
        or (isinstance(value, float) and isfinite(value))
    ):
        return {"kind": "literal", "value": value}
    msg = (
        f"Unsupported database default {value!r} on {field.model_field_name!r}. "
        "Use SqlDefault for an explicit SQL expression."
    )
    raise InvalidMigrationError(msg)


def historical_db_default(default: dict[str, Any] | None) -> dict[str, Any]:
    """Return ORM kwargs for a serialized default (including explicit NULL)."""
    if default is None or default["kind"] == "none":
        return {}
    value = default["value"]
    factories = {
        "sql": SqlDefault,
        "json": json.loads,
        "datetime": datetime.fromisoformat,
        "date": date.fromisoformat,
        "time": time.fromisoformat,
        "uuid": UUID,
        "decimal": Decimal,
    }
    factory = factories.get(default["kind"])
    if factory is not None:
        value = factory(value)
    return {"db_default": value}
