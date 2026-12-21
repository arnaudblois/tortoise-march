"""Exercise the migration format independently of a live ORM registry."""

from datetime import UTC, date, datetime, time
from decimal import Decimal
from uuid import UUID

import pytest
from tortoise import fields
from tortoise.fields.db_defaults import Now, SqlDefault

from tortoisemarch.database_defaults import extract_db_default, historical_db_default
from tortoisemarch.exceptions import InvalidMigrationError
from tortoisemarch.schema_editor import PostgresSchemaEditor


@pytest.mark.parametrize(
    ("field", "expected"),
    [
        (fields.DatetimeField(db_default=datetime(2026, 1, 1, tzinfo=UTC)), "datetime"),
        (fields.DateField(db_default=date(2026, 1, 1)), "date"),
        (fields.TimeField(db_default=time(12, 30)), "time"),
        (
            fields.DecimalField(
                max_digits=6,
                decimal_places=2,
                db_default=Decimal("3.40"),
            ),
            "decimal",
        ),
        (fields.UUIDField(db_default=UUID(int=1)), "uuid"),
        (fields.JSONField(db_default={"colors": ["red", "blue"]}), "json"),
        (fields.IntField(db_default=0), "literal"),
        (fields.BooleanField(db_default=False), "literal"),
        (fields.TextField(db_default=""), "literal"),
        (fields.TextField(null=True, db_default=None), "literal"),
    ],
)
def test_historical_defaults_restore_the_original_type(field, expected):
    """Historical fields need Python values even when SQL uses strings."""
    saved = extract_db_default(field)
    assert saved["kind"] == expected
    restored = historical_db_default(saved)["db_default"]
    assert type(restored) is type(field.db_default)
    assert restored == field.db_default


def test_expression_and_literal_with_same_text_have_distinct_sql():
    """Only explicit SQL nodes may skip string quoting."""
    sql = extract_db_default(fields.DatetimeField(db_default=Now()))
    expr = historical_db_default(sql)["db_default"]
    assert isinstance(expr, SqlDefault)
    assert expr.get_sql(dialect="postgres") == "CURRENT_TIMESTAMP"
    literal = extract_db_default(fields.TextField(db_default="CURRENT_TIMESTAMP"))
    editor = PostgresSchemaEditor()
    assert editor.sql_add_field(
        "log",
        "created",
        "DatetimeField",
        {"db_default": sql},
    ).endswith(
        "DEFAULT CURRENT_TIMESTAMP;",
    )
    assert editor.sql_add_field(
        "log",
        "body",
        "TextField",
        {"db_default": literal},
    ).endswith(
        "DEFAULT 'CURRENT_TIMESTAMP';",
    )


def test_unspecified_and_explicit_null_are_distinct():
    """Legacy, absent and explicit NULL defaults must round-trip separately."""
    absent = extract_db_default(fields.IntField())
    assert absent == {"kind": "none"}
    assert historical_db_default(absent) == {}
    assert historical_db_default(None) == {}
    explicit = extract_db_default(fields.IntField(null=True, db_default=None))
    assert historical_db_default(explicit) == {"db_default": None}


def test_json_defaults_compare_by_content():
    """An object and encoded JSON with different key order describe one default."""
    first = fields.JSONField(db_default={"a": [], "b": False})
    second = fields.JSONField(db_default='{"b":false,"a":[]}')
    assert extract_db_default(first) == extract_db_default(second)


@pytest.mark.parametrize(
    "invalid",
    [
        fields.JSONField(db_default={"data": float("nan")}),
        fields.JSONField(db_default="invalid"),
        fields.FloatField(db_default=float("inf")),
    ],
)
def test_invalid_defaults_fail_before_writing_migrations(invalid):
    """Invalid SQL literals need a diagnostic during extraction."""
    with pytest.raises(InvalidMigrationError, match="database default"):
        extract_db_default(invalid)
