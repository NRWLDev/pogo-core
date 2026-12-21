from __future__ import annotations

import contextlib
import logging
import typing as t

from pogo_core import error
from pogo_core.migration import applied_order, load_migrations
from pogo_core.util import sql

if t.TYPE_CHECKING:
    from pathlib import Path

    import asyncpg

    from pogo_core.migration import Migration
    from pogo_core.types import Logger

logger_ = logging.getLogger(__name__)


def transaction(db: asyncpg.Connection, migration: Migration) -> t.AsyncContextManager[object]:
    """Run a migration in its own transaction, unless it opts out with `transaction: false`."""
    return db.transaction() if migration.use_transaction else contextlib.nullcontext()


async def apply(  # noqa: PLR0913
    db: asyncpg.Connection,
    migrations_dir: Path,
    *,
    schema_name: str,
    logger: Logger | None = None,
    include_plugins: bool = False,
    plugin: str = "",
) -> None:
    """Apply the unapplied migrations in `migrations_dir`, and those of installed plugins if requested.

    `plugin` names the plugin that owns `migrations_dir`, recorded with each migration applied from it: pass it when
    applying a plugin's migrations directly, so they are recorded as `include_plugins` records them. Plugins found
    with `include_plugins` are always recorded under their entry point names.
    """
    logger = logger or logger_
    async with sql.lock(db, logger):
        await sql.ensure_pogo_sync(db)
        migrations = await sql.read_migrations(
            migrations_dir,
            db,
            schema_name=schema_name,
            plugin=plugin,
            include_plugins=include_plugins,
        )
        migrations = load_migrations(migrations)

        for migration in migrations:
            try:
                if not migration.applied:
                    logger.warning("Applying %s", migration.id)
                    if migration.schema_name is not None:
                        await sql.create_schema(db, schema_name=migration.schema_name)
                    async with sql.search_path(db, migration.schema_name), transaction(db, migration):
                        await migration.apply(db)
                        await sql.migration_applied(
                            db,
                            migration.id,
                            migration.hash,
                            schema_name=migration.schema_name or schema_name,
                            plugin=migration.plugin,
                        )
            except Exception as e:
                msg = f"Failed to apply {migration.id}"
                raise error.BadMigrationError(msg) from e


async def rollback(  # noqa: PLR0913
    db: asyncpg.Connection,
    migrations_dir: Path,
    *,
    schema_name: str,
    count: int | None = None,
    logger: Logger | None = None,
    include_plugins: bool = False,
) -> None:
    """Roll back the latest `count` applied migrations (all if None), and those of installed plugins if requested.

    Migrations are rolled back latest applied first, as recorded in the database: migrations that don't depend on each
    other (such as a plugin's and the project's) can be applied in either order, so only the database knows which ran
    last. A migration is never rolled back while one that depends on it is applied.
    """
    logger = logger or logger_
    async with sql.lock(db, logger):
        await sql.ensure_pogo_sync(db)
        migrations = await sql.read_migrations(
            migrations_dir,
            db,
            schema_name=schema_name,
            include_plugins=include_plugins,
        )
        applied = [m for m in load_migrations(migrations) if m.applied]
        times = {
            schema: await sql.get_applied_times(db, schema_name=schema)
            for schema in {m.schema_name or schema_name for m in applied}
        }
        applied_times = {m.id: times[m.schema_name or schema_name][m.id] for m in applied}
        to_rollback = list(reversed(applied_order(applied, applied_times)))[:count]

        # Check the whole plan first, so an inconsistent history rolls nothing back.
        still_applied = {m.id for m in applied}
        for migration in to_rollback:
            dependents = sorted(m.id for m in applied if migration.id in m.depends_ids and m.id in still_applied)
            if dependents:
                msg = (
                    f"Can't roll back {migration.id} while {', '.join(dependents)}, which depends on it, is applied: "
                    "the recorded application order disagrees with the migration dependencies."
                )
                raise error.BadMigrationError(msg)
            still_applied.discard(migration.id)

        for migration in to_rollback:
            try:
                logger.warning("Rolling back %s", migration.id)

                async with sql.search_path(db, migration.schema_name), transaction(db, migration):
                    await migration.rollback(db)
                    await sql.migration_unapplied(
                        db,
                        migration.id,
                        schema_name=migration.schema_name or schema_name,
                    )
            except Exception as e:
                msg = f"Failed to rollback {migration.id}"
                raise error.BadMigrationError(msg) from e
