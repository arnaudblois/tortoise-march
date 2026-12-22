# Changelog

All notable changes to this project will be documented in this file.

## Unreleased

### Fixed and added

- Preserve integer widths and integer primary-key generation, including manual IDs. Generated integer keys use PostgreSQL identity columns. Forward repairs initialise new identity sequences beyond existing keys.
- Track Python defaults independently from database defaults, including falsey literals, explicit NULL and SQL expressions. A required column added with a literal Python default receives a temporary backfill default which is removed in the same migration.
- Resolve the physical columns of both sides of foreign keys and one-to-one relations. Respect `db_constraint=False` and retain timestamp flags in historical models.
- Track implicit many-to-many tables, including pair uniqueness, foreign keys, explicit through models and historical ORM relations. Support through-table and key renames with data retention.
- Require Tortoise ORM 1.1.8 or later for runtime database-default support. The development lock uses 1.1.9.
- Keep `migrate --sql` from creating recorder tables and `makemigrations --check-only` from creating migration directories.
- Replace fake migration history atomically and execute the same source bytes used for each checksum.
- Handle table-only and indexed field renames, release reused index and constraint names before replacement, and detach foreign keys before dropping referenced tables.
- Preserve multiline defaults in SQL scripts. Warn before making an existing column required even if it has a default.
- Reject unsupported index methods and predicates during generation to avoid silently creating plain indexes.
- Target the original constraint name when dropping or restoring a composite unique rule on foreign keys or custom columns. Preserve named constraints across Python field renames that keep the same SQL column.
- Exercise generated migration histories and rollback with Hypothesis. Run CI on PostgreSQL 16 and 19.
- Use uv for development, CI, building and publishing. Verify the installed wheel's CLI before uploading the distributions.

### Upgrading from 0.1.0

If you have migrations from 0.1.0, follow the [upgrade guide](docs/upgrading.md)
before applying new migrations. It covers integer primary keys, legacy database
defaults, foreign keys and many-to-many tables.

## 0.1.0

Initial public release.

### Added

- Django-style migration workflow for Tortoise ORM via `makemigrations` and `migrate`.
- Python-based migration files with explicit operations for schema evolution.
- Deterministic model-state tracking and diffing for migration generation.
- Included migration locations with namespaced recorder entries.
- Migration integrity checks using per-file SHA-256 checksums.
- CLI support for forward/backward targets, SQL preview mode, and `--fake`.
- Development-only `--rewrite-history` flag to reset and rebuild recorded migration history from current files.
- Data migration scaffolding support through empty migration generation.
- Postgres support with unit and integration test coverage.
