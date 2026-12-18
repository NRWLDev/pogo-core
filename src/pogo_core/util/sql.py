from __future__ import annotations

import contextlib
import logging
import typing as t

import asyncpg

from pogo_core.migration import Migration
from pogo_core.util import plugins

if t.TYPE_CHECKING:
    from pathlib import Path

    from pogo_core.types import Logger

logger_ = logging.getLogger(__name__)

# Advisory lock key shared by every pogo run against a database (first 8 bytes of sha256("pogo"), signed).
LOCK_ID = 2858557222222929426


def quote_identifier(name: str) -> str:
    """Quote an identifier (such as a schema name) for interpolation into SQL."""
    return '"' + name.replace('"', '""') + '"'


@contextlib.asynccontextmanager
async def lock(db: asyncpg.Connection, logger: Logger | logging.Logger | None = None) -> t.AsyncGenerator[None, None]:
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


async def read_migrations(
    migrations_location: Path,
    db: asyncpg.Connection | None,
    *,
    schema_name: str,
    plugin: str = "",
    include_plugins: bool = False,
) -> list[Migration]:
    applied_migrations = await get_applied_migrations(db, schema_name=schema_name) if db else set()

    migrations = [
        Migration(path.stem, path, applied_migrations, plugin=plugin)
        for path in migrations_location.iterdir()  # noqa: ASYNC240
        if path.suffix in {".py", ".sql"}
    ]

    if include_plugins:
        plugins_ = plugins.discover_migrations()
        for plugin_name, plugin_ in plugins_:
            migrations_ = await read_migrations(
                plugin_.migrations,
                db,
                schema_name=plugin_.schema or schema_name,
                plugin=plugin_name,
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


async def v0_upgrade(db: asyncpg.Connection) -> None:
    """Create pogo tables in v0 schema (single-column PK, no schema_name)."""
    async with db.transaction():
        stmt = """
        CREATE TABLE public._pogo_migration (
            migration_hash VARCHAR(64),  -- sha256 hash of the migration id
            migration_id VARCHAR(255),   -- The migration id (ie path basename without extension)
            applied TIMESTAMPTZ,         -- When this id was applied
            PRIMARY KEY (migration_hash)
        );
        """
        await db.execute(stmt)

        stmt = """
        CREATE TABLE public._pogo_version (
            version INT NOT NULL PRIMARY KEY,
            installed TIMESTAMPTZ
        );
        """
        await db.execute(stmt)

        stmt = """
        INSERT INTO public._pogo_version (version, installed) VALUES (0, clock_timestamp());
        """
        await db.execute(stmt)


async def v1_upgrade(db: asyncpg.Connection) -> None:
    """Update pogo tables to v1 schema (multi-column PK, add schema_name)."""
    async with db.transaction():
        stmt = """
        ALTER TABLE public._pogo_migration
        ADD COLUMN schema_name VARCHAR(64);      -- Host schema for this set of migrations.
        """
        await db.execute(stmt)

        stmt = """
        UPDATE public._pogo_migration SET schema_name = 'public';
        """
        await db.execute(stmt)

        stmt = """
        ALTER TABLE public._pogo_migration
        ALTER COLUMN schema_name SET NOT NULL,
        DROP CONSTRAINT _pogo_migration_pkey,
        ADD PRIMARY KEY (migration_hash, schema_name);
        """
        await db.execute(stmt)

        stmt = """
        INSERT INTO public._pogo_version (version, installed) VALUES (1, clock_timestamp());
        """
        await db.execute(stmt)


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
    async with lock(db):
        version = await get_pogo_version(db)

        if version is None:
            await v0_upgrade(db)
            version = 0

        if version == 0:
            await v1_upgrade(db)
            version = 1


async def migration_applied(
    db: asyncpg.Connection,
    migration_id: str,
    migration_hash: str,
    *,
    schema_name: str,
) -> None:
    stmt = """
    INSERT INTO public._pogo_migration (
        migration_hash,
        migration_id,
        schema_name,
        applied
    ) VALUES (
        $1, $2, $3, clock_timestamp()
    )
    """
    await db.execute(stmt, migration_hash, migration_id, schema_name)


async def migration_unapplied(db: asyncpg.Connection, migration_id: str, *, schema_name: str) -> None:
    stmt = """
    DELETE FROM public._pogo_migration
    WHERE migration_id = $1 AND schema_name = $2
    """
    await db.execute(stmt, migration_id, schema_name)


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
