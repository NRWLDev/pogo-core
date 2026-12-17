# Code smell report

Review of `main` at `1e95493` (2026-12-17). Nothing here has been changed; each item is a suggestion to pick up
(or reject) separately.

Items marked **Verified** were reproduced against the installed package. The rest come from reading the code; items 2
and 3 in particular have no test covering them and deserve one before any fix.

## Bugs and risks

### 1. Squashing crashes on `CREATE TYPE` and similar statements (Verified)

`src/pogo_core/squash.py:134-176`

When sqlglot cannot parse a statement it falls back to `parse()`, which looks for one of `TABLE`, `AGGREGATE`, `INDEX`,
`SCHEMA`, `EXTENSION` or `TRIGGER`. For anything else (`CREATE TYPE`, `CREATE DOMAIN`, `CREATE SEQUENCE` with options
sqlglot rejects) `idx` is `None` and sqlparse fails inside `token_next_by`:

```text
CREATE TYPE mood AS ENUM ('a') -> TypeError: unsupported operand type(s) for +=: 'NoneType' and 'int'
```

`pogo squash` and `pogo validate` then stop with a traceback. Return `identifier=None` when no keyword matches (the
callers already report "Can not extract table") and add `TYPE`, `DOMAIN`, `SEQUENCE`, `VIEW`, `FUNCTION` to the list.

### 2. No lock around migrations

`src/pogo_core/util/migrate.py:39-62`, `src/pogo_core/util/sql.py:144-153`

Two processes migrating the same database at once (two deploy replicas, a deploy overlapping a manual run) both read
the applied set, both apply the same migration, and the second fails or, for non-transactional migrations, applies it
twice. `ensure_pogo_sync` has the same race on first install (both try to `CREATE TABLE _pogo_migration`). A session
advisory lock (`SELECT pg_advisory_lock(<constant>)`, released in `finally`) around sync, read and apply serialises
runs at almost no cost.

### 3. Plugin migrations with their own schema are recorded under the host schema

`src/pogo_core/util/sql.py:47-56`, `src/pogo_core/util/migrate.py:49-59`

`read_migrations` reads a plugin's applied set from `plugin.schema`, but `apply` records every migration with the
caller's `schema_name`, and does not switch `search_path` for the plugin. For a plugin with `schema="x"`:

- its tables are created in the host schema, not `x`;
- it is recorded as applied in the host schema, so the next run (reading from `x`) applies it again.

`rollback` has the mirror image. Storing the schema on `Migration` and using it in `migration_applied`,
`migration_unapplied` and `search_path` would make the two sides agree. The existing plugin test only uses a plugin
without a schema.

### 4. Schema names are interpolated into SQL

`src/pogo_core/util/sql.py:25`, `:185-197`

`SET search_path TO {schema_name}` is unquoted, while `CREATE SCHEMA "{schema_name}"` is quoted. Besides allowing SQL
injection through a schema name, the two disagree for mixed-case names: `--create-schema` creates `"MySchema"`, and the
search path then points at `myschema`, which does not exist. Quote consistently with proper escaping
(`'"' + name.replace('"', '""') + '"'`), or set the path with
`SELECT set_config('search_path', $1, false)` and a quoted identifier.

### 5. Every migration is loaded twice per run

`src/pogo_core/util/migrate.py:50-54`, `:77-82`

`topological_sort([m.load() for m in migrations])` loads every migration, then the loop calls `migration.load()`
again. For Python migrations that executes the module twice (any import-time side effect runs twice); for SQL it
re-reads and re-parses every file. The second `load()` can go.

### 6. A global registry of migrations

`src/pogo_core/migration.py:91`, `:105`, `:176`

`Migration.__migrations` is a class-level dict that every `Migration(...)` writes into and dependency resolution reads
from. It is never cleared, so:

- migrations from previous calls (other directories, other plugins, temporary migrations created by `pogo new`) stay
  resolvable as dependencies;
- two plugins with the same migration id overwrite each other;
- long-running processes and test suites accumulate entries.

Passing the set of migrations being loaded into `load()` (or resolving dependencies in `read_migrations`) removes the
hidden state.

### 7. `squash.remove` rewrites by plain text replacement

`src/pogo_core/squash.py:52-56`

`content.replace(current.id, new_depends)` replaces the id anywhere in the dependent file (comments, strings, longer
ids that contain it). Rewriting only the `-- depends:` line or `__depends__` assignment is safer.

### 8. Timestamps use `now()`

`src/pogo_core/util/sql.py:95`, `:123`, `:170`

`now()` is the transaction start time, so every migration applied in one transaction gets the same `applied` value.
`clock_timestamp()` records when each row was actually written (the NRWL convention).

## Maintainability

### 9. `read_sql_migration` returns a seven-tuple

`src/pogo_core/migration.py:34-87`

Callers unpack `_, _, _, _, _, apply_statements, rollback_statements`. A small dataclass (`SqlMigration`) makes call
sites readable and lets fields be added without touching every caller. The `apply` and `rollback` closures are also
identical apart from the statement list; one factory function would do.

### 10. Splitting on marker text

`src/pogo_core/migration.py:44`, `:64`

`contents.split("-- migrate: apply")` fails with the misleading "No '-- migrate: apply' found" when the marker appears
twice (for example in a comment). `str.partition` plus an explicit count check gives an accurate message.

### 11. `Migration.hash` hashes the id, not the content

`src/pogo_core/migration.py:97`

The name suggests a checksum, but editing an applied migration is not detected. Keeping the id hash for the primary
key is fine; an additional content checksum, compared on `apply`, would warn about edited migrations.

### 12. Small items

- `migration.py:203-206`: `find_heads` builds `dependents` as a list, so the membership test is O(n²); use a set.
- `migrate.py:21-36`: the custom `transaction` context manager can be `db.transaction() if migration.use_transaction
  else contextlib.nullcontext()`.
- `migration.py:185-187`: overriding `__doc__` with a property is surprising; a `message` attribute is clearer
  (keep `__doc__` as an alias if anything uses it).
- `squash.py:75`, `:117`: the squashed file is `<latest>.sql.squash`, so the temporary `Migration` gets the id
  `<latest>.sql` (and is added to the global registry from item 6).
- `squash.py:201`: when no table is found, `str(ident)` turns `None` into the identifier `"None"`.
- `util/plugins.py:21`: `sorted(ret)` compares `Plugin` dataclasses when two names tie (a `TypeError`); sort with
  `key=lambda p: p[0]`.
- `types.py`: the `Logger` protocol is untyped (with six `noqa`) and includes the deprecated `warn`.
- `util/testing.py:28`, `:48`: two `ty: ignore` comments that disappear if the `db`/`database_dsn` check narrows the
  type (for example by branching on `database_dsn is not None` directly).
- `squash.py:183`: `ParseError` subclasses `Exception` rather than `BadMigrationError`, so callers catching pogo's
  error type miss it.
