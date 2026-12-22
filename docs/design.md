# Contributor guide

## Follow one change through the system

A migration has two jobs. It updates PostgreSQL and describes the state
later migrations will see. Every operation must keep these two views in
agreement. A green SQL assertion alone can miss a replay bug.

| Stage | Code under `src/tortoisemarch/` | Question to ask |
| --- | --- | --- |
| Discover | `loader.py`, `conf.py` | Can a fresh checkout load the same files in the same order? |
| Extract | `extractor.py`, `database_defaults.py` | Which ORM metadata affects SQL or a future historical model? |
| Compare | `model_state.py`, `differ.py` | Can the old state become the new state without losing rows? |
| Validate | `makemigrations.py`, `schema_filtering.py` | Does the renderer implement every detected change? |
| Serialize | `operations.py`, `writer.py` | Can the generated file be imported without today's application code? |
| Apply | `migrate.py`, `schema_editor.py`, `recorder.py` | Does the preview agree with the committed database change? |
| Reverse | `base.py`, `historical_models.py` | Can each reverse callback see the schema at its own position? |

### Why generation runs offline

`makemigrations` reconstructs the old state with `mutate_state` and extracts
the new state from registered models. Tortoise needs initialized apps to
resolve fields and relation targets. A private copy of the configuration
points at in-memory SQLite for that initialization. The database that
will receive the migration may be offline or several files behind. SQL
generation still targets PostgreSQL. The optional introspection module
only sees a subset of schema metadata and cannot reconstruct Python defaults
or relationship names.

### Why some unchanged keys survive compaction

An `AlterField` stores a patch to the preceding field. Missing options inherit
earlier values. Newly generated alterations carry `explicit=True` so they
can keep a legacy database default and still describe both physical columns.
Unmarked migrations retain their original option handling. Some keys
need to survive even when they are unchanged.

- The old physical column identifies the target before a rename. Rollback
  needs the new name to find the same column.
- Changing `unique` may also create or remove a non-unique index. Preserve
  the `index` flag on both sides so the renderer can decide.
- An explicit `None` can clear a previous override. Dropping that key would
  leave the old value in state and repeat the migration on every run.
- A legacy migration with no `db_default` key used the Python default as a
  SQL default. In the new format, `{"kind": "none"}` means no SQL default
  and `{"kind": "literal", "value": None}` means an explicit SQL NULL.
  Keeping these representations distinct prevents unrelated edits from
  removing defaults that 0.1.0 created.

Keep historical operation constructors loadable. Editing an applied file
breaks the recorder checksum. When behaviour changes, add a regression
fixture using the old payload and a forward repair. See
[upgrading](upgrading.md) for examples.

### Why operation order matters

A foreign key requires its referenced table. The differ sorts new models by
enforced foreign keys and drops removed models in reverse dependency order.
A self-reference is legal inside its own table definition. A cycle spanning
multiple tables needs separate creation and constraint steps. Remove foreign
keys on surviving tables before dropping their targets.

PostgreSQL constraint names must be distinct within a table. Unique and
exclusion constraints also need a free name for their backing index in
the schema. March checks both namespaces, including indexes created,
removed or renamed by `AlterField`. It removes dependent indexes
before their columns, then drops obsolete tables after detaching incoming
foreign keys. Rollback releases replacement names before restoring old objects.
A cycle of constraint renames needs a temporary name in a separate migration.

PostgreSQL keeps object names on a column or table rename. March renames
the objects it named itself. For older foreign keys it keeps the original
name and resolves the constraint by column when a later change needs to
drop it. See [upgrading](upgrading.md#foreign-keys-with-custom-columns).

### Concurrent generation

Writers use a reentrant file lock in the migration directory. The CLI
holds it from reading history through publishing the new file, so a
waiting process sees the latest state. The writer also locks number
allocation and publication when called directly. It writes the formatted
file in a temporary subdirectory and creates the final path with an atomic
hard link. The filesystem must support file locking and hard links.
`--check-only` remains read-only and reserves no number. This lock does
not coordinate database migrations. Run one `migrate` process per database.

### Why a constraint name can differ from its columns

For `Book.Meta.unique_together = (("author", "title"),)`, the original SQL
renderer names the constraint `book_author_title_uniq`. Its columns are
`author_id` and `title`. Compare the physical columns when deciding whether
two definitions enforce the same rule. Use the original declaration to
derive the name for a drop or rename. Using `book_author_id_title_uniq`
would let `DROP CONSTRAINT IF EXISTS` succeed while leaving the rule in place.

The reverse case also matters. Suppose `title` becomes `subtitle` and both
use `source_field="display_name"`. An explicitly named constraint may keep
its SQL name and columns. A `RenameConstraint` with equal names updates the
logical field reference in history without issuing SQL. Otherwise the next
comparison can propose rebuilding the constraint.

### Why historical models are temporary

Suppose a file adds a column, runs Python and adds a second column.
On rollback, the second column is gone when the reverse callback runs.
Building models from the final schema would cause the ORM to select a
missing column. March replays state forward to capture the schema at each
Python callback, then consumes those snapshots in reverse.

Tortoise caches SQL by connection, schema and table. Two historical versions
of one table share that cache key despite having different insert columns.
The historical registry temporarily removes conflicting entries and restores
them on exit. Keep historical model references inside the callback.

### Why checksums and execution share source bytes

A same-length edit within one second can leave a timestamp-based Python
bytecode cache entry looking valid. The runner reads a file's bytes once,
computes its checksum and compiles those same bytes. This also keeps an
edit made while a route is executing from changing the code under an
already computed checksum. Migration files are trusted executable code.
Keep work inside operations because discovery and previews import modules.

## Testing a change

Use `uv sync --locked` to match the CI environment. If you change
dependencies, run `uv lock` and commit `uv.lock` with `pyproject.toml`.
The lockfile pins the development environment. The wheel uses the dependency
ranges in `pyproject.toml` so applications can resolve compatible versions.
CI tests the locked dependencies on Python 3.13 with PostgreSQL 16 and 19.
It also runs the suite on Python 3.12 with Tortoise ORM 1.1.8 on PostgreSQL 16.
To reproduce the minimum-version run with a disposable database, run
`uv run --python 3.12 --locked --with tortoise-orm==1.1.8 python -m pytest`.

Follow [development setup](index.md#development) to start the disposable
PostgreSQL server. The tests share a database and reset the public schema,
so run them serially. During development, narrow the run by behaviour.

```bash
uv run pytest -m "not postgres"
uv run pytest -m postgres tests/test_schema_fidelity_integration.py
uv run pytest
uv run ruff check src tests
uv run black --check src tests
uv run mkdocs build --strict
```

For a new schema feature, test the full sequence.

1. Extract the smallest model that exhibits the behaviour. Include a falsey
   value, a custom physical name or a prior-version payload where relevant.
2. Generate and import a real migration file. Reconstruct the project state.
   Repeating the diff against the same models should yield no operations.
3. Preview the SQL, apply it on PostgreSQL, and inspect both catalog metadata
   and actual inserts. Include a row created before the change.
4. Reverse the migration and verify the original schema and rows. If reversal
   could destroy information, test the explicit refusal instead.
5. Check failure paths. A failed file must leave its schema changes and its
   recorder entry uncommitted. Review snapshot changes as migration code.

### Property-based tests

Hypothesis generates short histories of edits to real Tortoise models.
Each history starts with two books and a mentorship between authors.
The title values fit the shortest generated column, and the books have
distinct, non-null titles. This lets the test combine length, uniqueness
and nullability changes without introducing invalid data.

- Offline, every generated file must reload, pass `--check-only` and
  preview the SQL that forward and reverse execution send to the driver.
  Separate cases ensure that a single destructive operation refuses
  rollback before sending SQL. Foreign key graphs are checked against
  Python's `graphlib` for cycles and dependency order.
- On PostgreSQL, build each target schema from scratch inside a savepoint,
  record its columns, constraints and indexes, then discard it. Apply the
  migration files to populated tables and compare against those records
  after each step in both directions. Check the original rows separately.
  A correct final schema alone could hide a dropped and recreated table.

The normal test run includes these properties. To see example counts or
repeat a run with a fixed seed, use the following commands. Add
`-m "not postgres"` to work offline.

```bash
uv run pytest tests/test_migration_properties.py tests/test_model_ordering.py --hypothesis-show-statistics
uv run pytest tests/test_migration_properties.py --hypothesis-seed=42
```

Hypothesis shrinks failures to a smaller input and caches examples in
`.hypothesis/`. Turn a useful failing history into an `@example` in the
test so a fresh checkout always exercises it. Create temporary files and
database transactions inside each example because a pytest fixture is
shared across all examples of one test.

## Releases

Use `uv version --bump patch` for a patch release or `uv version X.Y.Z` to
set a specific version. Commit `pyproject.toml`, `uv.lock` and the changelog
together. After merging to `main`, tag that commit with the version, optionally
prefixed with `v`, and publish a GitHub Release. CI rejects a mismatched tag.

Every branch builds a source distribution and wheel with `uv build --no-sources`.
CI runs the wheel's `tortoisemarch --version` in an isolated environment to
catch missing package files or a broken console entry point. The upload jobs
use those same artifacts so builds never need publishing credentials.

- Pushes to `main` deploy the docs and publish a development build to TestPyPI
  using `TEST_PYPI_API_TOKEN`. The run ID and attempt number distinguish
  retries. Only the build checkout gets the development suffix.
- Published releases sign the distributions and use `uv publish` with PyPI
  trusted publishing. The upload job uses the `pypi` GitHub environment,
  which must match the environment configured in PyPI's trusted publisher
  for `ci.yml`. Only this upload job can request a GitHub identity token.
