# API and configuration

## Finding the project

Run the CLI from the project root. March first looks for
`[tool.tortoisemarch]` in `pyproject.toml`. If that section is absent,
it reads `[tortoisemarch]` from `.tortoisemarch.cfg` in the same directory.
Settings from the two files do not merge. A configuration file is required
for the CLI except when using `show-sql --location`.

```toml
[tool.tortoisemarch]
tortoise_orm = "myproj.settings:TORTOISE_ORM"
src_folder = "src"
location = "migrations"
include_locations = [
    { label = "billing", path = "vendor/billing/migrations" },
]
```

Equivalent INI configuration uses a JSON array for `include_locations`.

```ini
[tortoisemarch]
tortoise_orm = myproj.settings:TORTOISE_ORM
src_folder = src
location = migrations
include_locations = [{"label": "billing", "path": "vendor/billing/migrations"}]
```

| Setting | Meaning | Environment override |
| --- | --- | --- |
| `tortoise_orm` | Required import path to a mapping or zero-argument factory returning one | `TORTOISEMARCH_TORTOISE_ORM` |
| `src_folder` | Import root added to Python's search path, defaults to `.` | `TORTOISEMARCH_SRC_FOLDER` |
| `location` | Project migration directory, defaults to `migrations` | `TORTOISEMARCH_LOCATION` |
| `include_locations` | Ordered list of earlier histories, defaults to empty | None |

Environment variables override the selected file. Relative configuration
paths start at the directory containing the file. The CLI's `--location`
overrides the project directory for that command.

### Included histories

March replays each included directory in order, followed by the project
directory. Within each one, every Python file except `__init__.py` must be
named `NNNN_description.py` with a unique four-digit prefix. A path string
uses the directory name as its label. Use explicit, unique labels when
directories have the same name.

For the example above, `billing:0001_initial` and `0001_initial` are distinct
recorder entries. To inspect an included file, run
`tortoisemarch show-sql billing:0001`. Register the included models in the
ORM configuration as well. A model present only in history looks like a
removed model to the generator.

The recorded migrations must form a continuous prefix of the combined order.
Inserting an unapplied included file before applied project files creates
a gap. March stops in this case. Restore the original order and plan a
forward migration for the change. Changing a label also changes the recorder
key, so keep labels stable.

## CLI reference

```text
tortoisemarch [-V | --version]
tortoisemarch makemigrations [--location DIR] [--name NAME] [--empty] [--check-only]
tortoisemarch show-sql MIGRATION [--location DIR]
tortoisemarch migrate [TARGET] [--location DIR] [--sql | --fake [--rewrite-history]]
```

- `--empty` creates a commented data migration template. `--name` sets the
  suffix after the numeric prefix. `--check-only` reports the proposed
  filename and exits with status 1 when a migration would be generated.
  Checking leaves the migration directory and its initializer untouched.
- `show-sql` imports the requested migration, so only inspect trusted
  migration files. With an explicit directory it skips project configuration
  and includes.
- `migrate --sql` reads recorder history and prints forward or reverse
  SQL. On an empty database it treats the missing recorder as empty.
  A preview cannot predict the effects of Python callbacks.
- `--fake` records or forgets every migration on the route without running
  operations. `--rewrite-history` requires `--fake` and plans from an empty
  history, replacing all existing entries through the target. It bypasses
  checksum validation. See [protecting history](index.md#protecting-history).

## Python entry points

```python
from pathlib import Path

from tortoisemarch.makemigrations import makemigrations
from tortoisemarch.migrate import migrate, show_migration_sql


async def preview(config: dict) -> str:
    location = Path("migrations")
    await makemigrations(tortoise_conf=config, location=location, check_only=True)
    return await migrate(tortoise_conf=config, location=location, sql=True)


async def preview_rollback() -> str:
    return await show_migration_sql("0002", location=Path("migrations"), reverse=True)
```

Supplying **both** `tortoise_conf` and `location` makes the call self-contained
and skips project configuration, including `include_locations`. Supplying
only one loads the other value and any includes from project configuration.
The commands initialize and close Tortoise connections. Run them in a
dedicated process if your application already has a running ORM context.

`makemigrations` also accepts `name`, `empty` and `check_only`. It returns
`None` and raises `InvalidMigrationError` on a failed check.
`migrate` accepts `target`, `sql`, `fake` and `rewrite_history`. It returns a
string in SQL mode, including an empty string when there is no SQL, and
`None` otherwise. Catch `tortoisemarch.exceptions.TortoiseMarchError` for
library errors. Exceptions from custom Python code may propagate directly.

### Writing an operation list

Subclass `tortoisemarch.base.BaseMigration` and declare `operations` as a
list of instances from `tortoisemarch.operations`. Operation constructors
are part of the migration file format and remain stable during 0.1.x.

| Area | Operations |
| --- | --- |
| Tables | `CreateModel`, `RenameModel`, `RemoveModel` |
| Columns | `AddField`, `AlterField`, `RenameField`, `RemoveField` |
| Indexes and constraints | `CreateIndex`, `RemoveIndex`, `AddConstraint`, `RenameConstraint`, `RemoveConstraint` |
| Join tables | `CreateManyToMany`, `AlterManyToMany`, `RemoveManyToMany` |
| PostgreSQL extensions | `AddExtension`, `RemoveExtension` |
| Data | `RunPython(func, reverse_func=None)` |

The package exports `ExclusionConstraint`, `FieldRef`, `RawSQL` and
`PostgresExtension` for [model declarations](postgresql.md).
Extraction, diffing and SQL rendering modules are implementation details.

### RunPython

Both callbacks may be synchronous or asynchronous. Arguments are positional.

| Signature | Use |
| --- | --- |
| `func()` | No context required |
| `func(apps)` | Query historical models with `apps.get_model("Book")` |
| `func(conn, schema_editor)` | Access the current transaction and schema editor |
| `func(conn, schema_editor, apps)` | Combine direct SQL and historical ORM access |

When apps share a class name, use the qualified state key, for example
`apps.get_model("billing.Invoice")`. Use `apps.keys()` to inspect available
keys. Historical models retain schema fields, relations and supported defaults.
Custom managers, methods and arbitrary Python default factories are unavailable.
Supply such values explicitly in the migration.

Keep data changes inside the provided transaction and avoid external side
effects. A failed migration can roll back a database update but cannot recall
an email. Omitting `reverse_func` makes the step irreversible. See the
[worked backfill](index.md#working-with-existing-rows).
