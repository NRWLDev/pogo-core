from __future__ import annotations

import contextlib
import dataclasses
import logging
import typing as t
from importlib import resources

import asyncpg

from pogo_core.migration import Migration
from pogo_core.util import plugins

if t.TYPE_CHECKING:
    import datetime as dt
    from pathlib import Path

    from pogo_core.types import Logger

logger_ = logging.getLogger(__name__)

# Advisory lock key shared by every pogo run against a database (first 8 bytes of sha256("pogo"), signed).
LOCK_ID = 2858557222222929426


def quote_identifier(name: str) -> str:
    """Quote an identifier (such as a schema name) for interpolation into SQL."""
    return '"' + name.replace('"', '""') + '"'


@contextlib.asynccontextmanager
async def lock(db: asyncpg.Connection, logger: Logger | None = None) -> t.AsyncGenerator[None, None]:
    """Hold the pogo advisory lock, waiting for any other run that holds it.

    The lock is session level, so it spans the per-migration transactions, and is re-entrant on one connection.
    """
    logger = logger or logger_
    if not await db.fetchval("SELECT pg_try_advisory_lock($1)", LOCK_ID):
        logger.warning("Waiting for another pogo run to release its lock.")
        await db.execute("SELECT pg_advisory_lock($1)", LOCK_ID)

    try:
        yield
    finally:
        try:
            await db.execute("SELECT pg_advisory_unlock($1)", LOCK_ID)
        except asyncpg.exceptions.InFailedSQLTransactionError:
            # The caller's transaction is aborted: the lock is released when the connection closes or is reset.
            logger.warning("Could not release the pogo lock, the surrounding transaction has failed.")


async def get_connection(
    connection_string: str,
    *,
    schema_name: str = "public",
    schema_create: bool = False,
) -> asyncpg.Connection:
    db = await asyncpg.connect(connection_string)

    if schema_create:
        await create_schema(db, schema_name=schema_name)

    await db.execute(f"SET search_path TO {quote_identifier(schema_name)}")
    await ensure_pogo_sync(db)

    return db


async def read_migrations(  # noqa: PLR0913
    migrations_location: Path,
    db: asyncpg.Connection | None,
    *,
    schema_name: str,
    plugin: str = "",
    plugin_schema: str | None = None,
    include_plugins: bool = False,
) -> list[Migration]:
    """Read migrations, and those of installed plugins if requested.

    A plugin's migrations live in, and are tracked against, the plugin's own schema when it defines one, otherwise
    the host's `schema_name`.
    """
    applied_migrations = await get_applied_migrations(db, schema_name=plugin_schema or schema_name) if db else set()

    migrations = [
        Migration(path.stem, path, applied_migrations, plugin=plugin, schema_name=plugin_schema)
        for path in migrations_location.iterdir()  # noqa: ASYNC240
        if path.suffix in {".py", ".sql"}
    ]

    if include_plugins:
        plugins_ = plugins.discover_migrations()
        for plugin_name, plugin_ in plugins_:
            migrations_ = await read_migrations(
                plugin_.migrations,
                db,
                schema_name=schema_name,
                plugin=plugin_name,
                plugin_schema=plugin_.schema,
            )
            migrations.extend(migrations_)

    return migrations


async def get_applied_migrations(db: asyncpg.Connection, *, schema_name: str) -> set[str]:
    stmt = """
    SELECT
        migration_id
    FROM public._pogo_migration
    WHERE schema_name = $1
    """
    results = await db.fetch(stmt, schema_name)

    return {r["migration_id"] for r in results}


async def get_applied_times(db: asyncpg.Connection, *, schema_name: str) -> dict[str, dt.datetime]:
    """Return when each applied migration in `schema_name` was applied, by migration id."""
    stmt = """
    SELECT
        migration_id,
        applied
    FROM public._pogo_migration
    WHERE schema_name = $1
    """
    results = await db.fetch(stmt, schema_name)

    return {r["migration_id"]: r["applied"] for r in results}


@dataclasses.dataclass(frozen=True)
class Upgrade:
    """An upgrade of pogo's own tables, read from `pogo_core/upgrades/<version>_<name>.sql`."""

    version: int
    name: str
    script: str


def pogo_upgrades() -> list[Upgrade]:
    """Return pogo's table upgrades, ordered by version."""
    upgrades = []
    for file in (resources.files("pogo_core") / "upgrades").iterdir():
        if file.name.endswith(".sql"):
            version, _, name = file.name.removesuffix(".sql").partition("_")
            upgrades.append(Upgrade(int(version), name, file.read_text()))

    return sorted(upgrades, key=lambda u: u.version)


async def apply_upgrade(db: asyncpg.Connection, upgrade: Upgrade) -> None:
    """Apply one table upgrade and record its version, atomically."""
    async with db.transaction():
        await db.execute(upgrade.script)
        await db.execute(
            "INSERT INTO public._pogo_version (version, installed) VALUES ($1, clock_timestamp())",
            upgrade.version,
        )


async def get_pogo_version(db: asyncpg.Connection) -> int | None:
    stmt = """
    SELECT exists (
        SELECT FROM pg_tables
        WHERE  schemaname = 'public'
        AND    tablename  = '_pogo_version'
    );
    """
    r = await db.fetchrow(stmt)
    if r is not None and not r["exists"]:
        return None

    stmt = "SELECT version FROM public._pogo_version ORDER BY version DESC LIMIT 1;"
    return await db.fetchval(stmt)


async def ensure_pogo_sync(db: asyncpg.Connection) -> None:
    """Bring pogo's own tables up to date, applying each newer upgrade in order."""
    async with lock(db):
        version = await get_pogo_version(db)
        for upgrade in pogo_upgrades():
            if version is None or upgrade.version > version:
                await apply_upgrade(db, upgrade)


async def migration_applied(
    db: asyncpg.Connection,
    migration_id: str,
    migration_hash: str,
    *,
    schema_name: str,
    plugin: str = "",
) -> None:
    stmt = """
    INSERT INTO public._pogo_migration (
        migration_hash,
        migration_id,
        schema_name,
        plugin,
        applied
    ) VALUES (
        $1, $2, $3, $4, clock_timestamp()
    )
    """
    await db.execute(stmt, migration_hash, migration_id, schema_name, plugin)


async def migration_unapplied(db: asyncpg.Connection, migration_id: str, *, schema_name: str) -> None:
    stmt = """
    DELETE FROM public._pogo_migration
    WHERE migration_id = $1 AND schema_name = $2
    """
    await db.execute(stmt, migration_id, schema_name)


@contextlib.asynccontextmanager
async def search_path(db: asyncpg.Connection, schema_name: str | None) -> t.AsyncGenerator[None, None]:
    """Run with `search_path` set to `schema_name`, restoring the current one after. None leaves it unchanged."""
    if schema_name is None:
        yield
        return

    current = await db.fetchval("SELECT current_setting('search_path')")
    await db.execute(f"SET search_path TO {quote_identifier(schema_name)}")
    try:
        yield
    finally:
        # Ignore a failed caller's transaction, rolling it back reverts the SET.
        with contextlib.suppress(asyncpg.exceptions.InFailedSQLTransactionError):
            await db.execute("SELECT set_config('search_path', $1, false)", current)


async def create_schema(db: asyncpg.Connection, *, schema_name: str) -> None:
    stmt = f"""
    CREATE SCHEMA IF NOT EXISTS {quote_identifier(schema_name)};
    """

    await db.execute(stmt)


async def drop_schema(db: asyncpg.Connection, *, schema_name: str) -> None:
    stmt = f"""
    DROP SCHEMA IF EXISTS {quote_identifier(schema_name)};
    """

    await db.execute(stmt)
