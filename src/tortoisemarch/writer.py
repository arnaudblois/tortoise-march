"""Write migration files with sequential numbering (0001, 0002, ...).

Each filename is "<NNNN>_<slug>.py". We auto-detect the next number by scanning
the migrations directory. Files are formatted with Black.
"""

import re
import textwrap
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory

import black
import click
from filelock import FileLock

from tortoisemarch.exceptions import InvalidMigrationError
from tortoisemarch.loader import iter_migration_files


def _safe_fragment(text: str) -> str:
    """Return a lowercase slug fragment safe for filenames."""
    return re.sub(r"[^a-z0-9_]+", "", text.lower().replace(".", "_"))


def _auto_name(operations: list, number: int) -> str:  # noqa: C901, PLR0912
    """Generate a default name based on the operations, like Django does.

    Operations are sorted by importance so model-level changes take precedence.
    """
    if number == 1:
        return "0001_initial.py"

    priority = {
        "AddExtension": 0,
        "RemoveExtension": 0,
        "CreateModel": 0,
        "RemoveModel": 0,
        "RenameModel": 0,
        "CreateManyToMany": 0,
        "RemoveManyToMany": 0,
        "AlterManyToMany": 1,
        "AddField": 1,
        "RemoveField": 1,
        "AlterField": 1,
        "RenameField": 1,
        "RunPython": 1,
        "CreateIndex": 2,
        "RemoveIndex": 2,
        "AddConstraint": 2,
        "RemoveConstraint": 2,
        "RenameConstraint": 2,
    }
    ranked_ops = sorted(
        enumerate(operations),
        key=lambda item: (
            priority.get(item[1].__class__.__name__, 9),
            item[0],
        ),
    )
    chosen = [op for _, op in ranked_ops[:2]]

    parts: list[str] = []
    for op in chosen:  # only first few, keep short
        cname = op.__class__.__name__
        if cname == "CreateModel":
            parts.append(f"create_{_safe_fragment(op.name)}")
        elif cname == "AddExtension":
            parts.append(f"addextension_{_safe_fragment(op.extension.name)}")
        elif cname == "RemoveExtension":
            parts.append(f"removeextension_{_safe_fragment(op.extension.name)}")
        elif cname == "RemoveModel":
            parts.append(f"remove_{_safe_fragment(op.name)}")
        elif cname in {"CreateManyToMany", "RemoveManyToMany", "AlterManyToMany"}:
            relation = (
                op.new_relationship if cname == "AlterManyToMany" else op.relationship
            )
            action = cname.removesuffix("ManyToMany").lower()
            parts.append(f"{action}_{_safe_fragment(relation['through'])}")
        elif cname == "AddField":
            parts.append(
                f"add_{_safe_fragment(op.model_name)}_{_safe_fragment(op.field_name)}",
            )
        elif cname == "RemoveField":
            parts.append(
                f"remove_{_safe_fragment(op.model_name)}_"
                f"{_safe_fragment(op.field_name)}",
            )
        elif cname == "AlterField":
            parts.append(
                f"alter_{_safe_fragment(op.model_name)}_{_safe_fragment(op.field_name)}",
            )
        elif cname == "RenameField":
            parts.append(
                f"rename_{_safe_fragment(op.model_name)}_{_safe_fragment(op.old_name)}",
            )
        elif cname == "RenameModel":
            old, new = op.old_name, op.new_name
            if old == new:
                old, new = op.old_db_table, op.new_db_table
            parts.append(f"rename_{_safe_fragment(old)}_to_{_safe_fragment(new)}")
        elif cname == "CreateIndex":
            cols = "_".join(op.columns) if getattr(op, "columns", None) else "index"
            parts.append(
                f"createindex_{_safe_fragment(op.model_name)}_"
                f"{_safe_fragment(cols)}",
            )
        elif cname == "RemoveIndex":
            parts.append(f"removeindex_{_safe_fragment(op.model_name)}")
        elif cname == "AddConstraint":
            parts.append(f"addconstraint_{_safe_fragment(op.model_name)}")
        elif cname == "RemoveConstraint":
            parts.append(f"removeconstraint_{_safe_fragment(op.model_name)}")
        elif cname == "RenameConstraint":
            parts.append(f"renameconstraint_{_safe_fragment(op.model_name)}")
        elif cname == "RunPython":
            parts.append("runpython")
    if len(operations) > 2:  # noqa: PLR2004
        parts.append("and_more")
    slug = "_".join(parts) if parts else "auto"
    return f"{number:04d}_{slug}.py"


def _slugify(name: str) -> str:
    """Return a filesystem-safe slug for the migration name."""
    slug = re.sub(r"\s+", "_", name.strip())
    return re.sub(r"[^A-Za-z0-9_]+", "", slug)


def _next_number(migrations_dir: Path) -> int:
    """Let discovery validate names before extracting their numeric prefixes."""
    if not migrations_dir.exists():
        return 1
    numbers = (
        int(file.stem.split("_", 1)[0]) for file in iter_migration_files(migrations_dir)
    )
    number = max(numbers, default=0) + 1
    if number > 9999:  # noqa: PLR2004 - the loader accepts four digits
        msg = "Migration numbers exhausted. The last supported prefix is 9999."
        raise InvalidMigrationError(msg)
    return number


def preview_migration_filename(
    operations: list,
    migrations_dir: str | Path,
    name: str | None = None,
    *,
    empty: bool = False,
) -> str:
    """Return the migration filename that would be created."""
    migrations_dir = Path(migrations_dir)
    number = _next_number(migrations_dir)
    if name:
        filename = f"{number:04d}_{_slugify(name)}.py"
    elif empty and not operations and number > 1:
        filename = f"{number:04d}_data_migration.py"
    else:
        filename = _auto_name(operations=operations, number=number)
    return filename


def migration_lock(directory: Path) -> FileLock:
    """Share one reentrant lock for CLI generation and direct writer calls."""
    return FileLock(directory.resolve() / ".tortoisemarch.lock", is_singleton=True)


def write_migration(
    operations: list,
    migrations_dir: str | Path,
    name: str | None = None,
    *,
    empty: bool = False,
) -> str:
    """Write a numbered migration file to `migrations_dir`.

    Args:
        operations: list of Operation instances (may be empty if `empty=True`).
        migrations_dir: Directory to write into.
        name: Optional human-readable suffix (slugified into the filename).
        empty: If True and operations is empty, scaffold a RunPython stub.

    Returns:
        The full path to the written migration file (as a string).

    """
    migrations_dir = Path(migrations_dir)
    migrations_dir.mkdir(parents=True, exist_ok=True)
    op_codes = [op.to_code() for op in operations]

    # Build import list dynamically from operations
    import_classes = sorted({op.__class__.__name__ for op in operations})
    if any(
        op.__class__.__name__
        in {"AddConstraint", "RemoveConstraint", "RenameConstraint"}
        for op in operations
    ):
        import_classes.append("ConstraintState")
        import_classes = sorted(set(import_classes))
    include_runpython_stub = empty and not operations
    if include_runpython_stub:
        import_classes.append("RunPython")

    # Always import ClassVar for Ruff compliance
    import_lines: list[str] = [
        "from typing import ClassVar",
        "from tortoisemarch.base import BaseMigration",
    ]
    if import_classes:
        import_lines.append(
            f"from tortoisemarch.operations import {', '.join(import_classes)}",
        )
    if any("FieldRef(" in code or "RawSQL(" in code for code in op_codes):
        import_lines.append("from tortoisemarch.constraints import FieldRef, RawSQL")
    if any("PostgresExtension(" in code for code in op_codes):
        import_lines.append("from tortoisemarch.extensions import PostgresExtension")
    import_block = "\n".join(import_lines)

    # Build operations block
    if include_runpython_stub:
        func_block = (
            "async def forwards(conn, schema_editor):\n"
            '\t"""Write forward data migration using the ORM."""\n'
            "\t...\n\n"
            "async def backwards(conn, schema_editor):\n"
            '\t"""Write reverse data migration if possible. Optional."""\n'
            "\t...\n\n"
        )
        ops_block = (
            "operations: ClassVar[list] = [\n"
            "# Fill in the functions above, then uncomment:\n"
            "# RunPython(forwards, reverse_func=backwards),\n"
            "]\n"
        )

    else:
        func_block = ""
        lines = [f"        {code}," for code in op_codes]
        ops_block = (
            "operations: ClassVar[list] = [\n"
            + ("\n".join(lines) + "\n" if lines else "")
            + "    ]\n"
        )

    with migration_lock(migrations_dir):
        (migrations_dir / "__init__.py").touch(exist_ok=True)
        filename = preview_migration_filename(
            operations,
            migrations_dir,
            name=name,
            empty=empty,
        )
        path = migrations_dir / filename
        header_doc = (
            f'"""Migration {filename}.\n\n'
            f'Generated {datetime.now(UTC).isoformat(timespec="seconds")} '
            "by TortoiseMarch.\n"
            '"""'
        )

        migration_block = textwrap.dedent(
            "class Migration(BaseMigration):\n"
            '\t"""Auto-generated migration."""\n'
            f"\t{ops_block}",
        )

        code = f"{header_doc}\n{import_block}\n{func_block}\n{migration_block}"
        code = black.format_str(code, mode=black.Mode())
        # Publish only a complete file. Linking on the same filesystem is
        # atomic and refuses to replace a file from a non-cooperating writer.
        with TemporaryDirectory(dir=migrations_dir) as staging:
            draft = Path(staging) / filename
            draft.write_text(code, encoding="utf-8")
            try:
                path.hardlink_to(draft)
            except FileExistsError as error:
                msg = f"Migration {filename} already exists. Re-run makemigrations."
                raise InvalidMigrationError(msg) from error
    click.echo(f"✅ Created migration {filename}")
    return str(path)
