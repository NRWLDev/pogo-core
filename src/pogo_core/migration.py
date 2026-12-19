from __future__ import annotations

import dataclasses
import hashlib
import importlib.util
import re
import typing as t

import asyncpg
import sqlparse

from pogo_core import error
from pogo_core.util import topologicalsort

if t.TYPE_CHECKING:
    import datetime as dt
    from pathlib import Path


MigrationFunc = t.Callable[[asyncpg.Connection], t.Coroutine[t.Any, t.Any, t.Any]]


def strip_comments(statement: str) -> str:
    return "\n".join([line for line in statement.split("\n") if not line.startswith("--")])


def terminate_statements(statements: list[str]) -> list[str]:
    """Clean up last statement, if its missing a `;` it can cause issues in squashes."""
    if statements and statements[-1][-1] != ";":
        stmt = statements.pop()
        statements.append(f"{stmt};")

    return statements


async def _execute(db: asyncpg.Connection, statements: list[str]) -> None:
    for statement in statements:
        # Skip comments
        statement_ = strip_comments(statement)
        if statement_:
            await db.execute(statement_)


@dataclasses.dataclass(frozen=True)
class SqlMigration:
    """A parsed sql migration."""

    message: str
    depends: list[str]
    use_transaction: bool
    apply_statements: list[str]
    rollback_statements: list[str]

    async def apply(self, db: asyncpg.Connection) -> None:
        await _execute(db, self.apply_statements)

    async def rollback(self, db: asyncpg.Connection) -> None:
        await _execute(db, self.rollback_statements)


def _split(contents: str, marker: str, path: Path) -> tuple[str, str]:
    count = contents.count(marker)
    if count != 1:
        msg = f"{path.name}: {'No' if count == 0 else 'Multiple'} '{marker}' found."
        raise error.BadMigrationError(msg)

    before, _, after = contents.partition(marker)
    return before, after


def read_sql_migration(path: Path) -> SqlMigration:
    """Read a sql migration.

    Parse the message, [depends], apply statements, and rollback statements.
    """
    contents = path.read_text()
    metadata, contents = _split(contents, "-- migrate: apply", path)

    if metadata.count("-- depends:") > 1:
        msg = f"{path.name}: Multiple '-- depends:' defined."
        raise error.BadMigrationError(msg)

    m = re.match(r".*--(.*)\s-- depends:(.*)[\s]?", metadata.strip())
    if m is None:
        msg = f"{path.name}: No '-- depends:' or message found."
        raise error.BadMigrationError(msg)

    apply_content, rollback_content = _split(contents, "-- migrate: rollback", path)

    return SqlMigration(
        message=m[1].strip(),
        depends=m[2].split(),
        use_transaction="-- transaction: false" not in metadata,
        apply_statements=terminate_statements(sqlparse.split(apply_content.strip())),
        rollback_statements=terminate_statements(sqlparse.split(rollback_content.strip())),
    )


class Migration:
    def __init__(
        self,
        mig_id: str,
        path: Path,
        applied_migrations: set[str] | None,
        plugin: str = "",
        schema_name: str | None = None,
    ) -> None:
        applied_migrations = applied_migrations or set()
        self.id = mig_id
        self.path = path
        self.hash: str = hashlib.sha256(mig_id.encode("utf-8")).hexdigest()
        self.plugin = plugin
        # A plugin's own schema; None runs and records the migration in the host project's schema.
        self.schema_name = schema_name
        self.message = ""
        self.use_transaction = True
        # Ids of the migrations this one depends on, as declared; resolved against a set by `load_migrations`.
        self.depends_ids: frozenset[str] = frozenset()
        self._apply: MigrationFunc | None = None
        self._rollback: MigrationFunc | None = None
        self.applied = self.id in applied_migrations

    def __repr__(self) -> str:
        return self.id

    @property
    def is_sql(self) -> bool:
        return self.path.suffix == ".sql"

    async def apply(self, db: asyncpg.Connection) -> None:
        if self._apply is None:
            return
        await self._apply(db)

    async def rollback(self, db: asyncpg.Connection) -> None:
        if self._rollback is None:
            return
        await self._rollback(db)

    def load(self) -> Migration:
        """Read the migration file: message, declared dependencies, apply and rollback."""
        if self.is_sql:
            sql_migration = read_sql_migration(self.path)
            self.message = sql_migration.message
            self.depends_ids = frozenset(sql_migration.depends)
            self._apply = sql_migration.apply
            self._rollback = sql_migration.rollback
            self.use_transaction = sql_migration.use_transaction
            return self

        spec = importlib.util.spec_from_file_location(str(self.path), str(self.path))
        if spec is None:
            msg = f"Could not import migration from '{self.path.name}': ModuleSpec not found"
            raise error.BadMigrationError(msg)
        if not spec.loader:  # pragma: no cover
            msg = f"Could not import migration from '{self.path.name}': ModuleSpec has no loader attached"
            raise error.BadMigrationError(msg)

        module = importlib.util.module_from_spec(spec)
        try:
            spec.loader.exec_module(module)
        except Exception as e:
            msg = f"Could not import migration from '{self.path.name}'"
            raise error.BadMigrationError(msg) from e

        self.message = (module.__doc__ or "").strip()
        self.depends_ids = frozenset(module.__depends__)
        self._apply = module.apply
        self._rollback = module.rollback
        self.use_transaction = getattr(module, "__transaction__", True)
        return self


def load_migrations(migrations: t.Iterable[Migration]) -> list[Migration]:
    """Load a complete set of migrations, check every dependency is in it, and sort them."""
    migration_list = [m.load() for m in migrations]
    ids = {m.id for m in migration_list}
    for m in migration_list:
        if not m.depends_ids <= ids:
            msg = f"Could not resolve dependencies for '{m.path.name}'"
            raise error.BadMigrationError(msg)

    return topological_sort(migration_list)


def topological_sort(migrations: t.Iterable[Migration]) -> list[Migration]:
    """Sort loaded migrations so each follows its dependencies; dependencies outside the set are ignored."""
    migration_list = list(migrations)
    by_id = {m.id: m for m in migration_list}
    dependency_graph = {m: {by_id[d] for d in m.depends_ids if d in by_id} for m in migration_list}
    try:
        return list(topologicalsort.topological_sort(migration_list, dependency_graph))
    except topologicalsort.CycleError as e:
        msg = "Circular dependencies among these migrations {}".format(
            ", ".join(m.id for m in e.args[1]),
        )
        raise error.BadMigrationError(msg) from e


def find_heads(migrations: t.Iterable[Migration]) -> list[Migration]:
    """Return the loaded migrations that no other migration in the set depends on."""
    migration_list = list(migrations)
    dependents = set().union(*(m.depends_ids for m in migration_list))
    return [m for m in migration_list if m.id not in dependents]


def applied_order(migrations: t.Iterable[Migration], applied: t.Mapping[str, dt.datetime]) -> list[Migration]:
    """Order sorted migrations as they were applied.

    Applied migrations come first, by when they were applied (`applied`, by migration id), then the unapplied ones in
    the order given. Migrations that don't depend on each other can be applied in either order, so only the database
    knows which ran last.
    """
    migration_list = list(migrations)
    position = {m.id: i for i, m in enumerate(migration_list)}
    done = sorted((m for m in migration_list if m.id in applied), key=lambda m: (applied[m.id], position[m.id]))
    return done + [m for m in migration_list if m.id not in applied]
