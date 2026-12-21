# 🐢 Tortoise March

Tortoise March generates reviewable Python migrations for [Tortoise ORM](https://tortoise.github.io/)
and applies them to PostgreSQL. All apps share one ordered migration history.
Each file describes schema changes as operations such as `CreateModel`,
`AlterField` and `AddConstraint`. Use `RunPython` to change data between
schema operations.

Choose March when you want a central migration directory, historical ORM
models for data migrations, or PostgreSQL features such as named constraints,
GiST exclusion constraints and explicit extension dependencies. Use one
migration system to manage a given schema so the recorded history stays
consistent.

[Documentation](https://arnaudblois.github.io/tortoise-march/) ·
[Upgrading from 0.1.0](docs/upgrading.md) ·
[PostgreSQL examples](docs/postgresql.md) ·
[API reference](docs/api.md)

## Quick start

Use Python 3.12 or later, Tortoise ORM `>=1.1.8,<2` and a PostgreSQL database.
The examples use Poetry. If your virtual environment is active, omit
`poetry run` from the commands.

```bash
poetry add tortoise-march
```

### 1. Register your models

Start with an empty database for this example. Set `DATABASE_URL` to its
PostgreSQL connection URL in your environment. If you already have a
Tortoise configuration, point March at that mapping in the next step.

```python
# myproj/models.py
from tortoise import fields, models


class Book(models.Model):
    title = fields.CharField(max_length=200)
```

```python
# myproj/settings.py
import os

TORTOISE_ORM = {
    "connections": {"default": os.environ["DATABASE_URL"]},
    "apps": {
        "models": {"models": ["myproj.models"], "default_connection": "default"},
    },
}
```

### 2. Configure March

Add this section to the project's `pyproject.toml`. Run commands from the
directory containing that file. For a `src/myproj/` layout, also set
`src_folder = "src"`.

```toml
[tool.tortoisemarch]
tortoise_orm = "myproj.settings:TORTOISE_ORM"
location = "migrations"
```

The CLI imports the configuration and initializes Tortoise itself. Keep
initialization and schema creation out of module import code because even
previews can import your settings.

### 3. Generate, inspect and apply

```bash
poetry run tortoisemarch makemigrations
poetry run tortoisemarch show-sql 0001
poetry run tortoisemarch migrate --sql
poetry run tortoisemarch migrate
poetry run tortoisemarch makemigrations --check-only
```

Open `migrations/0001_initial.py` before applying it. Expect a `CreateModel`
for `Book`, a generated integer primary key and a required title. The last
command should report no changes. Commit the migration with the model change.

## Which command should I use?

| Goal | Command | What it reads |
| --- | --- | --- |
| Generate the next file | `makemigrations` | All migration files and registered models |
| Check for model changes without migrations in CI | `makemigrations --check-only` | Same comparison, exits with an error if a migration is needed |
| Scaffold a data migration | `makemigrations --empty --name fill_titles` | File numbers in the project directory |
| Inspect one migration | `show-sql 0002` | The selected migration, without a database connection |
| Preview the route to a target | `migrate 0002 --sql` | Files and the database recorder |
| Apply all pending files | `migrate` | Files and the database recorder |
| Move forward or backward | `migrate 0002` | Stops with the target still applied |

Generation compares your models with the schema described by **all files on
disk**, including pending ones. This lets two developers generate the same
next migration even if their databases are at different points. A clean
`--check-only` says the files describe the models. It cannot detect manual
database edits.

Targets accept a unique prefix or a full filename without `.py`. For example,
moving from `0004` to `0002` reverses `0004` and then `0003`. Preview first.
Removing a column or a table loses data, and some operations refuse automatic
rollback. SQL previews skip Python callbacks. Review their code separately.

## Working with existing rows

Suppose `Book` needs a required `slug` computed from its ID. Start by adding
`slug = fields.CharField(max_length=64, null=True)`. Then run

```bash
poetry run tortoisemarch makemigrations --name add_slug
poetry run tortoisemarch makemigrations --empty --name fill_slugs
```

Replace the generated empty stub with the following migration. The scaffold's
`RunPython` line is commented out until you supply the function.

```python
from tortoisemarch.base import BaseMigration
from tortoisemarch.operations import RunPython


async def forwards(apps):
    Book = apps.get_model("Book")
    async for book in Book.filter(slug__isnull=True):
        book.slug = f"book-{book.id}"
        await book.save(update_fields=["slug"])


class Migration(BaseMigration):
    operations = [RunPython(forwards)]
```

Use `apps.get_model` because your current `Book` class may already include
columns that do not exist at this step. This example deliberately omits a
reverse function. Clearing slugs on rollback could erase later edits.

Apply these two files with `migrate`. Verify that no rows still have a null
slug and that new writes supply one. Remove `null=True`, generate the final
migration, confirm the backfill, and run `migrate` again. A new default on an
existing column only affects future writes. See [defaults and identity
columns](docs/postgresql.md) for the simpler case of adding a constant value.

## Protecting history

March records each file's name and SHA-256 checksum in
`tortoisemarch_applied_migrations`. A migration and its recorder update
commit together. If the third file fails, the first two remain applied.
Restore missing or edited files from version control and put corrections in
a new migration. Even formatting an applied file changes its checksum.

- Use `--fake` only after verifying that the database already matches **every
  step** on the planned route. It changes recorder entries and skips schema
  and data operations.
- `migrate --fake --rewrite-history` replaces recorded history from the
  current files in a single transaction. Reserve this for disposable
  development databases. It cannot repair schema drift.
- Review inferred renames, drops and generated SQL before applying. Run
  one migration process at a time for each database.

See the [configuration reference](docs/api.md) for included migrations and
the [upgrade guide](docs/upgrading.md) for databases created using 0.1.0.

## Development

```bash
git clone https://github.com/arnaudblois/tortoise-march.git
cd tortoise-march
poetry install
poetry run pytest -m "not postgres"
poetry run ruff check src tests
poetry run black --check src tests
poetry run mkdocs build --strict
```

The PostgreSQL tests **drop and recreate the public schema** before each
test. Use the disposable server from `compose.yml` on port 5445. To select a
different disposable database, set `TORTOISEMARCH_TEST_DATABASE_URL`.
The suite ignores the application's `DATABASE_URL` to prevent accidental resets.

```bash
docker compose up -d --wait postgres
poetry run pytest
docker compose down
```

Use `poetry run mkdocs serve` to preview documentation. The
[contributor guide](docs/design.md) explains the migration lifecycle,
compatibility rules, regression tests and release process.

MIT © [Arnaud Blois](https://github.com/arnaudblois)
