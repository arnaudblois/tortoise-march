# Upgrading from 0.1.0

Version 0.1.0 could generate incorrect PostgreSQL schemas for integer primary
keys, database defaults, custom foreign keys and many-to-many relationships.
The fixes affect newly generated migrations. Existing migration files still
produce the SQL they originally produced, so you may need a new migration to
repair a database created with 0.1.0.

## Before applying new migrations

This version of March requires Tortoise ORM 1.1.8 or later (below 2.0). Run
migration generation and preview the pending SQL.

```bash
uv run tortoisemarch makemigrations
uv run tortoisemarch migrate --sql
```

Compare the SQL with your database. In particular, if you previously repaired
columns or created tables by hand, check whether the new migration will try to
make those same changes again. Keep your applied migration files intact.

After reviewing the migration, apply it and check that generation is stable.

```bash
uv run tortoisemarch migrate
uv run tortoisemarch makemigrations --check-only
```

## Integer primary keys

A model with `fields.BigIntField(primary_key=True)` may have been migrated as
an ordinary `INTEGER PRIMARY KEY` in 0.1.0. It should have a `BIGINT` column that
generates IDs automatically. Tortoise March now uses PostgreSQL identity columns
for generated integer keys, and respects `generated=False` for manually assigned IDs.

For an existing table, the generated migration widens the column if necessary,
adds an identity sequence and sets it so the next generated value is above the
largest existing ID. If the column already has a sequence or a different SQL
default, inspect it before applying this migration. Reconcile any earlier manual
repair first. Widening an integer column cannot be reversed automatically because
its rows may subsequently contain values outside the old integer range.

## Python defaults and database defaults

Consider this field on a `Product` model.

```python
stock = fields.IntField(default=7, db_default=42)
```

When you call `Product.create()` without specifying `stock`, Tortoise supplies
`7`. A SQL insert that omits `stock` receives `42` from PostgreSQL. Use
`db_default` for a persistent SQL default, including `0`, `False`, an empty
string, explicit `None` (SQL `NULL`), or an expression such as `Now()`.

When adding a required field with a scalar Python default, March temporarily
uses that value as a SQL default to fill existing rows, then drops the SQL
default. A declared `db_default` stays on the column. For a required field with
only a callable Python default, add the field as nullable, fill it in a data
migration, then make it required.

### Removing a legacy SQL default

Version 0.1.0 used scalar Python defaults as persistent SQL defaults. Suppose
`Product.stock` was declared as `fields.IntField(default=7)`. The older
migration created the column with `DEFAULT 7`. If that declaration stays the
same, future migration generation preserves the old SQL default.

To keep the Python default and remove the SQL default, generate an empty migration.

```bash
uv run tortoisemarch makemigrations --empty --name remove_stock_default
```

Replace its contents with the following code, adapting the model, table and
field names to your project.

```python
from tortoisemarch.base import BaseMigration
from tortoisemarch.operations import AlterField


class Migration(BaseMigration):
    operations = [
        AlterField(
            model_name="Product",
            db_table="product",
            field_name="stock",
            old_options={"type": "IntField", "default": 7},
            new_options={
                "type": "IntField",
                "default": 7,
                "db_default": {"kind": "none"},
            },
        ),
    ]
```

Check for the following statement in the preview. Rolling back this
operation restores `DEFAULT 7`.

```sql
ALTER TABLE "product" ALTER COLUMN "stock" DROP DEFAULT;
```

## Foreign keys with custom columns

Suppose `Parent.id` has `source_field="parent_key"` and `Child.parent` has
`source_field="parent_ref"`. The expected constraint is on `child.parent_ref`
and references `parent.parent_key`. Older March migrations could use
`parent_id` or `id` in the SQL instead. They could also create a constraint even
when the field declared `db_constraint=False`.

Check the physical column names and foreign keys in PostgreSQL (for example,
with `\d child` in `psql`). Review any generated column renames and constraint
changes. If you have already corrected the database by hand, see the procedure
below. Rename a referenced column in a separate migration from changes to the
local FK column or its enforcement.

New migrations name foreign keys explicitly. Names longer than 63 UTF-8
bytes include a digest of the full name, so columns with a common prefix
remain distinguishable. Legacy migrations still let PostgreSQL choose
the name, which may have a numeric suffix. Keep those files unchanged.

When a new migration must drop a legacy key, its SQL preview includes a
`DO` block. At execution it locks the table and finds the single-column
foreign key by the physical column in PostgreSQL's catalog. If none or
more than one matches, the migration fails and its transaction rolls back.
Inspect the constraints with `\d` in `psql` and resolve the discrepancy
in a reviewed migration. Reversing a change to an implicit key restores
the foreign key rule. PostgreSQL may assign a different name.

### Renaming legacy fields

New alterations preserve index and uniqueness information independently
of a field's legacy SQL default. An indexed `title` renamed to `subtitle`
on `book` also renames `book_title_idx` to `book_subtitle_idx`. If an
earlier migration already renamed only the column, inspect the existing
object names and correct any mismatch in a new migration.

### Composite unique constraints

If you removed a `unique_together` rule involving a relation or a custom
column, check the table with `\d` in `psql`. An older migration may have
tried to drop a different constraint name and left the rule in place.
For example, check for `book_author_title_uniq` even if an earlier migration
dropped `book_author_id_title_uniq`. A clean `--check-only` cannot detect
this difference. If the rule is obsolete, remove it by its actual name
in a new migration after reviewing the affected columns.

## Many-to-many tables

An ordinary `Book.tags` many-to-many relationship can use a table named
`book_tag` containing `book_id` and `tag_id`. Version 0.1.0 omitted implicit
join tables. March now generates a `CreateManyToMany` operation for this
relationship. If you defined a registered through model yourself, that model
continues to define the table, its fields and constraints.

If the implicit table is missing, apply the generated migration normally.
If the table already exists, compare its two columns, types, nullability,
foreign keys, delete actions and pair uniqueness with the generated SQL.
Reconcile differences before proceeding. Check the names of the constraints and
indexes too. If pair uniqueness is enabled, March uses an index name such as
`book_tag_book_id_tag_id_uniq` and PostgreSQL foreign key names such as
`book_tag_book_id_fkey`.

- If an earlier migration already creates this table, set `adopt_existing=True`
  on the new, unapplied `CreateManyToMany` operation. This records the
  relationship in migration state. March checks that the table exists.
  Compare its schema yourself. Rolling back adoption leaves the table in
  place.
- If you created the table outside migration history, keep the generated
  `CreateManyToMany` operation so fresh databases will create it. Follow the
  procedure below for changes that already exist in your database.

## Changes already applied by hand

If a generated repair has already been applied to a database, put that repair
in its own migration file. After verifying that every change in that migration
is already present and that the preceding migrations are applied, mark it as
applied on that database with `--fake`. For a repair in migration 0007,
preview the route and confirm that it contains only that repair.

```bash
uv run tortoisemarch migrate 0007 --sql
uv run tortoisemarch migrate 0007 --fake
```

This records the migration and its checksum without executing its SQL. Fresh
databases still run it normally. If the repair was already recorded in an
earlier hand-written migration, you can instead add an `AlterField` with
identical `old_options` and `new_options` describing the verified column to
bring March's field state into sync without issuing additional DDL.

## Data migrations

Historical models used by `RunPython` now retain `auto_now` and `auto_now_add`,
database defaults, and the Python default factories `list`, `dict` and
`uuid.uuid4`. For other application callables, provide the value explicitly in
your data migration.

## Many-to-many limitations

Through-table renames and non-overlapping key renames preserve
existing rows. Removing an implicit join table deletes its rows, so March
cannot automatically roll back that removal.

Use a custom migration for the following changes.

- Changing the endpoint models or key types of a many-to-many relationship.
- Switching between an implicit table and a registered through model.
- Renaming a model table involved in a tracked many-to-many relationship.

Rename a relationship and its through table in separate migrations. Implicit
through-table names must be lowercase and unqualified.
