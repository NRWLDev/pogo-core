from __future__ import annotations

import typing as t

from pogo_core.util import migrate, sql

if t.TYPE_CHECKING:
    from pathlib import Path

    import asyncpg

    from pogo_core.types import Logger


async def apply(  # noqa: PLR0913
    migrations: Path,
    *,
    db: asyncpg.Connection | None = None,
    database_dsn: str | None = None,
    schema_name: str = "public",
    schema_create: bool = False,
    include_plugins: bool = False,
    logger: Logger | None = None,
) -> None:
    """Apply all unapplied migrations, on `db` or a connection opened to `database_dsn`.

    Plugin migrations are included when `include_plugins` is set, as `pogo apply` does.
    """
    if db is not None:
        db_ = db
    elif database_dsn is not None:
        db_ = await sql.get_connection(database_dsn, schema_name=schema_name, schema_create=schema_create)
    else:
        msg = "One of db or database_dsn are required to apply migrations."
        raise ValueError(msg)

    try:
        await migrate.apply(
            db_,
            migrations,
            schema_name=schema_name,
            logger=logger,
            include_plugins=include_plugins,
        )
    finally:
        if db is None:
            await db_.close()


async def rollback(  # noqa: PLR0913
    migrations: Path,
    *,
    db: asyncpg.Connection | None = None,
    database_dsn: str | None = None,
    schema_name: str = "public",
    include_plugins: bool = False,
    logger: Logger | None = None,
) -> None:
    """Roll back all applied migrations, on `db` or a connection opened to `database_dsn`.

    Plugin migrations are included when `include_plugins` is set.
    """
    if db is not None:
        db_ = db
    elif database_dsn is not None:
        db_ = await sql.get_connection(database_dsn, schema_name=schema_name)
    else:
        msg = "One of db or database_dsn are required to rollback migrations."
        raise ValueError(msg)

    try:
        await migrate.rollback(
            db_,
            migrations,
            schema_name=schema_name,
            logger=logger,
            include_plugins=include_plugins,
        )
    finally:
        if db is None:
            await db_.close()
