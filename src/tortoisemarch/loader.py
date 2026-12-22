"""Load and apply all migrations to reconstruct the full schema state.

This module scans the migration directory for migration files, imports them,
executes their `Migration.mutate_state(state)` (classmethod) in order, and
returns a `ProjectState` representing the schema after all migrations.
"""

import importlib.util
import re
import sys
from collections.abc import Iterable
from pathlib import Path
from types import ModuleType

from tortoisemarch.exceptions import DiscoveryError, InvalidMigrationError
from tortoisemarch.model_state import ProjectState
from tortoisemarch.utils import safe_module_fragment

__all__ = [
    "apply_migration_to_state",
    "import_module_from_path",
    "iter_migration_files",
    "load_migration_state",
]

# Matches files like "0001_initial.py" and captures the number as group(1)
_MIGRATION_RE = re.compile(r"^(\d{4})_.*\.py$")


def import_module_from_path(
    file_path: Path,
    module_name: str,
    *,
    source: bytes | None = None,
) -> ModuleType:
    """Import a module from a filesystem path.

    Args:
        file_path: Path to the Python module (.py).
        module_name: Unique module name to register in sys.modules.
        source: Exact bytes already read for checksum validation, if available.

    Returns:
        The imported module object.

    Raises:
        DiscoveryError: If import machinery cannot load/execute the module.

    """
    spec = importlib.util.spec_from_file_location(module_name, file_path)
    if spec is None or spec.loader is None:  # pragma: no cover - extremely rare
        msg = f"Cannot load spec for module '{module_name}' from '{file_path}'."
        raise DiscoveryError(msg)

    module = importlib.util.module_from_spec(spec)
    previous = sys.modules.get(module_name)
    sys.modules[module_name] = module
    try:
        # Timestamp-based .pyc files can survive a same-size edit in the same
        # second. Execute the source we checked, even during rapid regeneration.
        if source is None:
            source = file_path.read_bytes()
        code = compile(source, str(file_path), "exec", dont_inherit=True)
        exec(code, module.__dict__)  # noqa: S102 - migrations are Python modules
    except Exception as exc:
        if previous is None:
            sys.modules.pop(module_name, None)
        else:
            sys.modules[module_name] = previous
        msg = (
            f"Error importing migration module '{module_name}' "
            f"from '{file_path}': {exc}"
        )
        raise DiscoveryError(msg) from exc
    return module


def apply_migration_to_state(state: ProjectState, module: ModuleType) -> None:
    """Apply a migration module to the given state.

    The module must define a `Migration` class with a classmethod
    `mutate_state(state: ProjectState) -> None`.
    """
    Migration = getattr(module, "Migration", None)  # noqa: N806
    if Migration is None:
        msg = f"Migration module '{module.__name__}' has no 'Migration' class."
        raise InvalidMigrationError(msg)

    mutate = getattr(Migration, "mutate_state", None)
    if mutate is None or not callable(mutate):
        msg = (
            f"'Migration' in module '{module.__name__}' has no callable 'mutate_state'."
        )
        raise InvalidMigrationError(msg)

    # Our BaseMigration.mutate_state is a @classmethod; call it directly on the class.
    mutate(state)


def iter_migration_files(migration_dir: Path) -> Iterable[Path]:
    """Yield migration files in numeric order, validating their names.

    Includes only files matching 'NNNN_*.py' (e.g. '0001_initial.py'), skipping
    '__init__.py'. Raises if non-conforming .py files are present or if two
    files reuse the same numeric prefix.
    """
    if not migration_dir.exists():
        msg = f"Migrations directory does not exist: {migration_dir}"
        raise DiscoveryError(msg)
    if not migration_dir.is_dir():
        msg = f"Migrations path is not a directory: {migration_dir}"
        raise DiscoveryError(msg)

    numbered: list[tuple[int, Path]] = []
    invalid: list[Path] = []
    files_by_number: dict[int, list[Path]] = {}

    for file in migration_dir.glob("*.py"):
        if file.name == "__init__.py":
            continue
        m = _MIGRATION_RE.match(file.name)
        if not m:
            invalid.append(file)
            continue
        number = int(m.group(1))
        numbered.append((number, file))
        files_by_number.setdefault(number, []).append(file)

    if invalid:
        bad = ", ".join(f.name for f in sorted(invalid))
        msg = (
            "Found non-conforming migration filenames. Expected 'NNNN_*.py'. "
            f"Offenders: {bad}"
        )
        raise InvalidMigrationError(msg)

    duplicates = {
        number: sorted(files, key=lambda path: path.name.casefold())
        for number, files in files_by_number.items()
        if len(files) > 1
    }
    if duplicates:
        lines = [
            f"  {number:04d}: {', '.join(file.name for file in files)}"
            for number, files in sorted(duplicates.items())
        ]
        msg = "Conflicting migration numbers detected:\n" + "\n".join(lines)
        raise InvalidMigrationError(msg)

    for _, path in sorted(numbered, key=lambda t: t[0]):
        yield path


def _apply_migrations_from_dir(
    state: ProjectState,
    migration_dir: Path,
    *,
    label: str | None = None,
) -> None:
    """Apply migrations from a directory into the project state."""
    prefix = safe_module_fragment(label) if label else "main"
    for file in iter_migration_files(migration_dir):
        mod_name = f"tm_mig_{prefix}_{file.stem}"
        module = import_module_from_path(file_path=file, module_name=mod_name)
        apply_migration_to_state(state, module)


def load_migration_state(
    migration_dir: Path | None,
    *,
    include_dirs: list[tuple[str, Path]] | None = None,
) -> ProjectState:
    """Load the full project state by applying all migration files in order.

    Args:
        migration_dir: Directory containing numbered migration files. Pass None
            to replay only included files before creating the first project file.
        include_dirs: Optional list of (label, path) pairs for extra migration dirs.

    Returns:
        A `ProjectState` representing the result of applying all migrations.

    Raises:
        DiscoveryError: If directory cannot be read/imported.
        InvalidMigrationError: If a migration module is malformed.

    """
    state = ProjectState()
    for label, path in include_dirs or []:
        _apply_migrations_from_dir(state, path, label=label)
    if migration_dir is not None:
        _apply_migrations_from_dir(state, migration_dir, label=None)
    return state
