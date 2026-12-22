<h1 align="center">
  <picture>
    <source srcset="tortoise-march-logo-1.webp">
    <img src="https://raw.githubusercontent.com/arnaudblois/tortoise-march/main/tortoise-march-logo-1.webp" width="192" alt="Tortoise March logo">
  </picture>
  <br>
  Tortoise March
</h1>

<p align="center">
  <strong>PostgreSQL migrations for Tortoise ORM</strong><br>
  <em>Slow and steady wins the schema migration.</em>
</p>

<p align="center">
  <a href="https://pypi.org/project/tortoise-march/"><img src="https://img.shields.io/pypi/v/tortoise-march?color=0a806b" alt="Latest release on PyPI"></a>
  <a href="https://pypi.org/project/tortoise-march/"><img src="https://img.shields.io/pypi/pyversions/tortoise-march" alt="Supported Python versions"></a>
  <a href="https://github.com/arnaudblois/tortoise-march/blob/main/LICENSE"><img src="https://img.shields.io/badge/license-MIT-8462b2" alt="MIT license"></a>
</p>

<p align="center">
  <a href="#quick-start">Quick start</a> ·
  <a href="#commands">Commands</a> ·
  <a href="#working-with-existing-rows">Data migrations</a> ·
  <a href="#postgresql-constraints">PostgreSQL</a> ·
  <a href="https://arnaudblois.github.io/tortoise-march/">Documentation</a>
</p>

<!-- Start of the shared guide -->

Tortoise March turns changes to your [Tortoise ORM](https://tortoise.github.io/)
models into Python migrations. Review each file alongside the model change,
preview the SQL, then apply it to PostgreSQL.

- **One history for all apps.** Keep every schema change in one ordered
  `migrations/` directory.
- **Historical models.** Use `RunPython` to query rows with the fields
  available at that step in the migration.
- **PostgreSQL constraints.** Declare indexes, named constraints and extensions
  on your models. March installs required extensions first.

**Upgrading from 0.1.0?** Read the [upgrade guide](docs/upgrading.md) before
applying new migrations. Existing files still generate their original SQL,
so some databases need a follow-up migration to repair keys or defaults.

## Quick start

Use **Python 3.12+**, **Tortoise ORM 1.1.8 or later (below 2.0)** and an empty
**PostgreSQL** database. Set `DATABASE_URL` to its connection URL. From your
application directory, install the published release with
[uv](https://docs.astral.sh/uv/). If you're starting in an empty directory,
run `uv init --bare` first.

```bash
uv add tortoise-march
```

Use `uv run` so the CLI can import your application's settings, models and
dependencies. If you installed with `pip install tortoise-march` in an
active virtual environment, omit `uv run` throughout.

### 1. Register your models

Already have a Tortoise configuration? [Point March at it](#2-configure-march)
and skip the sample app. Otherwise, start with a single book model.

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

Add this section to `pyproject.toml` and run commands from the same directory.
For a `src/myproj/` layout, also set `src_folder = "src"`.

```toml
[tool.tortoisemarch]
tortoise_orm = "myproj.settings:TORTOISE_ORM"
location = "migrations"
```

The CLI imports the settings and initializes Tortoise for you. Keep database
setup out of module imports so generating a file cannot create tables by accident.

For a separate `.tortoisemarch.cfg` file or migrations supplied by another
app, see the [configuration reference](docs/api.md). March plans included
directories first. A label distinguishes `vendor:0001_initial` from your
project's `0001_initial`.

### 3. Generate, inspect and apply

```bash
uv run tortoisemarch makemigrations
uv run tortoisemarch show-sql 0001
uv run tortoisemarch migrate --sql
```

Open `migrations/0001_initial.py` and find the `CreateModel` operation for `Book`.
Check that the SQL creates the `book` table with a required `title` column.
When you're ready, apply the migration and check that the files match the models.

```bash
uv run tortoisemarch migrate
uv run tortoisemarch makemigrations --check-only
```

Expect `No changes detected.` Commit the migration with your model change.

## Commands

Prefix each command with `uv run tortoisemarch`.

| Command | What it does |
| --- | --- |
| `makemigrations --name add_slug` | Generate a named migration from model changes. |
| `makemigrations --check-only` | Exit with an error if a migration is missing. Useful in CI. |
| `makemigrations --empty --name fill_slugs` | Create a stub for a data migration. |
| `show-sql 0002` | Print one file's forward SQL without connecting to PostgreSQL. |
| `migrate --sql` | Preview pending SQL using the database's recorded history. |
| `migrate` | Apply all pending migrations. |
| `migrate 0002 --sql` | Preview the SQL needed to reach a target. |
| `migrate 0002` | Move forward or backward, leaving the target applied. |

**Checking changes.** `makemigrations` compares models with every migration
file, including pending ones. This keeps generation independent of which
migrations you've applied locally. A clean `--check-only` cannot detect manual
edits to the database. Use `--location` to override the migration directory.

**Rolling back.** Targets accept a unique prefix or a full name without `.py`.
Going from `0004` to `0002` reverses `0004` and then `0003`. Preview first.
Dropping a column loses its data, and some operations refuse automatic rollback.
Review Python callbacks separately because SQL previews skip them.

## Working with existing rows

Suppose every book needs a required slug based on its ID. Existing rows need
a value before PostgreSQL can enforce `NOT NULL`.

**Add the column.** Start with `slug = fields.CharField(max_length=64, null=True)`
on `Book`. Generate the schema change and a separate migration to fill in the slugs.

```bash
uv run tortoisemarch makemigrations --name add_slug
uv run tortoisemarch makemigrations --empty --name fill_slugs
```

**Backfill the rows.** Replace the contents of `migrations/0003_fill_slugs.py`
with this migration.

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

**Why use `apps.get_model`?** Your current `Book` class may already include
columns that don't exist at step `0003`. The historical model lets this
migration run on a fresh database years later. It includes the schema, but
omits custom methods and managers.

**Make the field required.** Run `migrate` to apply both files. Verify that
every row has a slug and that new writes supply one. Remove `null=True`,
run `makemigrations`, confirm the backfill when prompted and apply the final
migration.

This backfill deliberately has no reverse function. Clearing slugs on rollback
could erase later edits. If your data change has a safe inverse, use
`RunPython(forwards, reverse_func=backwards)`. See the
[supported callback signatures](docs/api.md#runpython).

For a constant value, see [defaults and identity columns](docs/postgresql.md#defaults-and-identity-columns).
A new default on an existing column affects future writes and leaves existing
rows unchanged.

## PostgreSQL constraints

A room can have consecutive bookings, but two bookings for the same room
must never overlap. PostgreSQL can enforce that rule even when two requests
arrive at once.

```py
from tortoise import fields, models
from tortoisemarch import ExclusionConstraint, FieldRef, PostgresExtension, RawSQL


class Booking(models.Model):
    room = fields.IntField()
    start_at = fields.DatetimeField()
    end_at = fields.DatetimeField()

    class Meta:
        tortoisemarch_extensions = (PostgresExtension("btree_gist"),)
        tortoisemarch_constraints = (
            ExclusionConstraint(
                name="no_overlapping_bookings",
                index_type="gist",
                expressions=(
                    (FieldRef("room"), "="),
                    (RawSQL("tstzrange(start_at, end_at, '[)')"), "&&"),
                ),
            ),
        )
```

Here, `btree_gist` lets the GiST index compare room numbers for equality.
The range includes its start and excludes its end (`[)`), so one booking
can start the moment another ends. March resolves `FieldRef` to a database
column and emits `RawSQL` verbatim. Use only trusted, static SQL expressions.

For unique and check constraints, import `UniqueConstraint` and `CheckConstraint`
from `tortoise.migrations.constraints` and declare them on `Meta.constraints`.
March also tracks `unique_together` and `unique=True`. Conditional unique
constraints are unsupported.

Renaming a constraint produces `RenameConstraint`. Changing its rule produces
a removal and an addition. See the
[constraint guide](docs/postgresql.md#indexes-and-constraints)
for more examples.

## Protecting history

March records each applied file's name and SHA-256 checksum in
`tortoisemarch_applied_migrations`. Each migration and its recorder update
commit together. If the third file fails, the first two remain applied.
Even reformatting a file changes its checksum. If a file is missing or has
changed, restore it from version control and put corrections in a new migration.

- Review inferred renames, drops and generated SQL before applying. Run
  one migration process at a time for each database.
- Use `migrate --fake` only after verifying that the database already reflects
  **every step** in the plan. It updates the recorder and skips the operations.
- Reserve `migrate --fake --rewrite-history` for disposable development databases.
  It replaces recorded history in a single transaction and cannot repair schema drift.

## Development

Install the checkout and its development tools, then run the checks that
work without a database.

```bash
git clone https://github.com/arnaudblois/tortoise-march.git
cd tortoise-march
uv sync --locked
uv run pytest -m "not postgres"
uv run ruff check src tests
uv run black --check src tests
uv run mkdocs build --strict
```

The PostgreSQL tests **drop and recreate the public schema** before each
test. The disposable PostgreSQL 18 service in `compose.yml` provides
`testdb` on `localhost:5445`. To use another disposable database, set
`TORTOISEMARCH_TEST_DATABASE_URL`. The suite ignores the application's
`DATABASE_URL` to prevent accidental resets.

```bash
docker compose up -d --wait postgres
uv run pytest
docker compose down
```

Preview the documentation with `uv run mkdocs serve`. The
[contributor guide](docs/design.md) covers the migration lifecycle,
property-based tests and publishing a release.
[Issues](https://github.com/arnaudblois/tortoise-march/issues) and pull
requests are welcome.

[MIT](https://github.com/arnaudblois/tortoise-march/blob/main/LICENSE) © [Arnaud Blois](https://github.com/arnaudblois)
