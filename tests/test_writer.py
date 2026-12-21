"""Test for the migration writer."""

from enum import StrEnum
from pathlib import Path

import pytest

from tortoisemarch.constraints import FieldRef, RawSQL
from tortoisemarch.exceptions import InvalidMigrationError
from tortoisemarch.extensions import PostgresExtension
from tortoisemarch.model_state import ConstraintState, FieldState, ModelState
from tortoisemarch.operations import (
    AddConstraint,
    AddExtension,
    CreateIndex,
    CreateModel,
    RenameModel,
)
from tortoisemarch.writer import write_migration


class Status(StrEnum):
    """Test Enum to check it is correctly handled by the migration writer."""

    ACTIVE = "active"
    INACTIVE = "inactive"


def test_write_migration_serializes_enum_default_to_literal(tmp_path):
    """Test that default to Enum are correctly handled."""
    ops = [
        CreateModel(
            name="User",
            db_table="user",
            fields=[
                (
                    "id",
                    "UUIDField",
                    {"primary_key": True, "default": "python_callable"},
                ),
                ("status", "CharField", {"default": Status.ACTIVE, "max_length": 16}),
            ],
        ),
    ]

    out_path = write_migration(ops, migrations_dir=tmp_path)
    code = (tmp_path / out_path.split("/")[-1]).read_text(encoding="utf-8")

    # The key property: the invalid repr "<Status.ACTIVE: 'active'>"
    # must not appear in the generated file.
    assert "<Status" not in code
    assert "default" in code
    assert (
        '{"default": "active", "max_length": 16}' in code
    )  # we expect enum.value to be emitted


def test_empty_migration_runpython_stub_is_valid(tmp_path: Path):
    """Test that we can create an empty RunPython migration."""
    path = Path(write_migration([], tmp_path, empty=True))
    content = path.read_text(encoding="utf-8")

    assert path.name.startswith("0001_initial")

    # Import present
    assert "from tortoisemarch.operations import RunPython" in content

    # Suggested invocation matches your RunPython signature
    assert "RunPython(forwards, reverse_func=backwards)" in content

    # Stub functions are present
    assert "async def forwards(" in content
    assert "async def backwards(" in content


def test_empty_migration_after_initial_is_data_migration(tmp_path: Path):
    """Empty migrations after the first should default to data_migration."""
    (tmp_path / "__init__.py").touch()
    (tmp_path / "0001_initial.py").write_text("# initial\n", encoding="utf-8")

    path = Path(write_migration([], tmp_path, empty=True))
    assert path.name.startswith("0002_data_migration")


def test_auto_name_includes_rename_model(tmp_path: Path):
    """Test that default migration name includes RenameModel operations."""
    # Simulate an existing initial migration so numbering starts at 0002.
    (tmp_path / "__init__.py").touch()
    (tmp_path / "0001_initial.py").write_text("# initial\n", encoding="utf-8")

    ops = [
        RenameModel(
            old_name="CompanyUser",
            new_name="CompanyMember",
            old_db_table="company_user",
            new_db_table="company_member",
        ),
    ]

    out_path = write_migration(ops, migrations_dir=tmp_path)
    fname = Path(out_path).name

    assert fname.startswith("0002_rename_companyuser_to_companymember")


def test_auto_name_uses_table_names_when_model_name_is_unchanged(tmp_path: Path):
    """A Meta.table change would otherwise read as a rename to the same name."""
    (tmp_path / "0001_initial.py").touch()
    operation = RenameModel(
        old_name="Account",
        new_name="Account",
        old_db_table="account",
        new_db_table="client",
    )

    path = Path(write_migration([operation], migrations_dir=tmp_path))
    assert path.name == "0002_rename_account_to_client.py"


def test_auto_name_prioritizes_models_over_indexes(tmp_path: Path):
    """CreateModel operations should win over CreateIndex in auto names."""
    (tmp_path / "__init__.py").touch()
    (tmp_path / "0001_initial.py").write_text("# initial\n", encoding="utf-8")

    ops = [
        CreateIndex(
            model_name="Book",
            db_table="book",
            columns=("author_id", "title"),
            name="book_author_id_title_idx",
        ),
        CreateModel(
            name="Book",
            db_table="book",
            fields=[
                (
                    "id",
                    "UUIDField",
                    {"primary_key": True, "default": "python_callable"},
                ),
            ],
        ),
        CreateIndex(
            model_name="Book",
            db_table="book",
            columns=("author_id", "title"),
            unique=True,
            name="book_author_id_title_uniq",
        ),
        CreateModel(
            name="Author",
            db_table="author",
            fields=[
                (
                    "id",
                    "UUIDField",
                    {"primary_key": True, "default": "python_callable"},
                ),
            ],
        ),
    ]

    out_path = write_migration(ops, migrations_dir=tmp_path)
    fname = Path(out_path).name

    assert fname.startswith("0002_create_book_create_author")
    assert fname.endswith("_and_more.py")


def test_compaction_removes_redundant_pk_flags(tmp_path: Path):
    """Primary keys should not serialize redundant unique/index/null flags."""
    ms = ModelState(
        name="Item",
        db_table="item",
        field_states={
            "id": FieldState(
                name="id",
                field_type="UUIDField",
                primary_key=True,
                unique=True,
                index=True,
                null=False,
            ),
        },
    )

    op = CreateModel.from_model_state(ms)
    _, _, opts = op.fields[0]
    assert opts == {"primary_key": True}


def test_write_migration_imports_expression_nodes_for_exclusion_constraints(
    tmp_path: Path,
):
    """Constraint codegen should import the helper nodes it renders."""
    path = Path(
        write_migration(
            [
                AddConstraint(
                    model_name="Booking",
                    db_table="booking",
                    constraint=ConstraintState(
                        kind="exclude",
                        name="booking_practitioner_window_excl",
                        expressions=(
                            (FieldRef("practitioner"), "="),
                            (RawSQL("tstzrange(start_at, end_at, '[)')"), "&&"),
                        ),
                        index_type="gist",
                    ),
                    fk_fields=("practitioner",),
                ),
            ],
            migrations_dir=tmp_path,
        ),
    )
    content = path.read_text(encoding="utf-8")

    assert "from tortoisemarch.constraints import FieldRef, RawSQL" in content
    assert (
        "from tortoisemarch.operations import AddConstraint, ConstraintState" in content
    )
    assert (
        'FieldRef("practitioner")' in content or "FieldRef('practitioner')" in content
    )
    assert "RawSQL(" in content


def test_write_migration_imports_postgres_extension_helpers(tmp_path: Path):
    """Extension codegen should import the typed declaration it renders."""
    ops = [AddExtension(extension=PostgresExtension("btree_gist"))]
    path = Path(write_migration(ops, migrations_dir=tmp_path))
    content = path.read_text(encoding="utf-8")

    assert "from tortoisemarch.extensions import PostgresExtension" in content
    assert "from tortoisemarch.operations import AddExtension" in content
    assert "AddExtension(extension=PostgresExtension" in content


def test_rejects_nonfinite_defaults_before_writing(tmp_path):
    """Python repr of a non-finite float would generate an unbound name."""
    operation = CreateModel(
        "Rate",
        "rate",
        [("value", "FloatField", {"default": float("nan")})],
    )
    with pytest.raises(InvalidMigrationError, match="Non-finite"):
        write_migration([operation], tmp_path)
    assert not list(tmp_path.glob("000*.py"))


def test_writer_rejects_numbers_the_loader_cannot_read(tmp_path):
    """A five-digit prefix would make every future discovery fail."""
    (tmp_path / "9999_final.py").touch()
    with pytest.raises(InvalidMigrationError, match="9999"):
        write_migration([], tmp_path, empty=True)
    assert not list(tmp_path.glob("10000*.py"))
