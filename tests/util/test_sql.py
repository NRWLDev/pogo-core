import asyncio
from unittest import mock

import asyncpg.exceptions
import pytest
from asyncpg import connect

from pogo_core.util import plugins, sql


async def assert_tables(db_session, tables):
    stmt = """
    SELECT tablename
    FROM pg_tables
    WHERE  schemaname = 'public'
    ORDER BY tablename
    """
    results = await db_session.fetch(stmt)

    assert [r["tablename"] for r in results] == tables


async def assert_schemas(db_session, schemas):
    stmt = """
    SELECT schema_name
    FROM information_schema.schemata
    WHERE  schema_name NOT IN ('pg_toast', 'pg_catalog', 'information_schema')
    ORDER BY schema_name
    """
    results = await db_session.fetch(stmt)

    assert [r["schema_name"] for r in results] == schemas


async def assert_primary_key_columns(db_session, table_name, columns):
    stmt = """
    SELECT a.attname
    FROM pg_index i
    JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey)
    WHERE i.indrelid = $1::regclass AND i.indisprimary
    ORDER BY array_position(i.indkey, a.attnum)
    """
    results = await db_session.fetch(stmt, f"public.{table_name}")
    assert [r["attname"] for r in results] == columns


async def has_column(db_session, table_name, column_name):
    stmt = """
    SELECT EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'public' AND table_name = $1 AND column_name = $2
    )
    """
    return await db_session.fetchval(stmt, table_name, column_name)


async def assert_has_column(db_session, table_name, column_name):
    assert await has_column(db_session, table_name, column_name) is True


async def assert_not_has_column(db_session, table_name, column_name):
    assert await has_column(db_session, table_name, column_name) is False


async def upgrade_to(db_session, version):
    for upgrade in sql.pogo_upgrades():
        if upgrade.version <= version:
            await sql.apply_upgrade(db_session, upgrade)


async def assert_version_0(db_session):
    assert await sql.get_pogo_version(db_session) == 0
    await assert_primary_key_columns(db_session, "_pogo_migration", ["migration_hash"])
    await assert_not_has_column(db_session, "_pogo_migration", "schema_name")


async def assert_version_1(db_session):
    assert await sql.get_pogo_version(db_session) == 1
    await assert_primary_key_columns(
        db_session,
        "_pogo_migration",
        [
            "migration_hash",
            "schema_name",
        ],
    )
    await assert_has_column(db_session, "_pogo_migration", "schema_name")
    await assert_not_has_column(db_session, "_pogo_migration", "plugin")


async def assert_version_2(db_session):
    assert await sql.get_pogo_version(db_session) == 2  # noqa: PLR2004
    await assert_primary_key_columns(db_session, "_pogo_migration", ["migration_hash", "schema_name"])
    await assert_has_column(db_session, "_pogo_migration", "plugin")


@pytest.fixture(autouse=True)
def connect_patch_(db_session, monkeypatch):
    monkeypatch.setattr(sql.asyncpg, "connect", mock.AsyncMock(return_value=db_session))


@pytest.mark.nosync
async def test_get_connection_syncs_tables(db_session):
    db = await sql.get_connection(db_session)

    await assert_tables(db_session, ["_pogo_migration", "_pogo_version"])
    assert db == db_session


@pytest.mark.nosync
async def test_get_connection_creates_schema(db_session):
    db = await sql.get_connection(db_session, schema_name="unit", schema_create=True)

    await assert_schemas(db_session, ["public", "unit"])
    assert db == db_session


@pytest.mark.nosync
@pytest.mark.parametrize("schema", [None, "unit"])
async def test_ensure_pogo_sync_creates_tables(db_session, schema):
    if schema:
        db_session = await sql.get_connection("", schema_name=schema, schema_create=True)

    await sql.ensure_pogo_sync(db_session)

    await assert_tables(db_session, ["_pogo_migration", "_pogo_version"])


@pytest.mark.nosync
@pytest.mark.parametrize("schema", [None, "unit"])
async def test_ensure_pogo_sync_handles_existing_tables(db_session, schema):
    if schema:
        db_session = await sql.get_connection("", schema_name=schema, schema_create=True)

    await sql.ensure_pogo_sync(db_session)
    await sql.ensure_pogo_sync(db_session)

    await assert_tables(db_session, ["_pogo_migration", "_pogo_version"])


@pytest.mark.parametrize("schema", [None, "unit"])
async def test_migration_applied(db_session, schema):
    if schema:
        db_session = await sql.get_connection("", schema_name=schema, schema_create=True)

    schema = schema or "public"
    await sql.migration_applied(db_session, "migration_id", "migration_hash", schema_name=schema)

    ids = await sql.get_applied_migrations(db_session, schema_name=schema)
    assert ids == {"migration_id"}


@pytest.mark.parametrize("schema", [None, "unit"])
async def test_get_applied_times(db_session, schema):
    if schema:
        db_session = await sql.get_connection("", schema_name=schema, schema_create=True)

    schema = schema or "public"
    await sql.migration_applied(db_session, "first", "first_hash", schema_name=schema)
    await sql.migration_applied(db_session, "second", "second_hash", schema_name=schema)
    await sql.migration_applied(db_session, "elsewhere", "elsewhere_hash", schema_name="other")

    times = await sql.get_applied_times(db_session, schema_name=schema)

    assert sorted(times) == ["first", "second"]
    assert times["first"] < times["second"]


@pytest.mark.parametrize("schema", [None, "unit"])
async def test_migration_unapplied(db_session, schema):
    if schema:
        db_session = await sql.get_connection("", schema_name=schema, schema_create=True)

    schema = schema or "public"

    await sql.migration_applied(db_session, "migration_id", "migration_hash", schema_name=schema)
    await sql.migration_unapplied(db_session, "migration_id", schema_name=schema)

    ids = await sql.get_applied_migrations(db_session, schema_name=schema)
    assert ids == set()


async def test_create_schema(db_session):
    await sql.create_schema(db_session, schema_name="unit")

    await assert_schemas(db_session, ["public", "unit"])


async def test_drop_schema(db_session):
    await db_session.execute("CREATE SCHEMA unit")

    await sql.drop_schema(db_session, schema_name="unit")

    await assert_schemas(db_session, ["public"])


@pytest.mark.nosync
async def test_v0_to_v1_upgrade_rolls_back_and_recovers(db_session):
    """Verify the v0->v1 upgrade is atomic and recoverable after a failure."""
    await upgrade_to(db_session, 0)

    await db_session.execute(
        "INSERT INTO public._pogo_migration (migration_hash, migration_id, applied) VALUES ($1, $2, now());",
        "20240101_01_abcde-first",
        "hash_aaa",
    )

    await db_session.execute("""
        CREATE FUNCTION _pogo_test_fail_update() RETURNS TRIGGER AS $$
        BEGIN RAISE EXCEPTION 'simulated update failure'; END;
        $$ LANGUAGE plpgsql;
    """)
    await db_session.execute("""
        CREATE TRIGGER _pogo_test_block_update
        AFTER UPDATE ON public._pogo_migration
        FOR EACH ROW EXECUTE FUNCTION _pogo_test_fail_update();
    """)

    with pytest.raises(asyncpg.exceptions.RaiseError, match="simulated update failure"):
        await sql.ensure_pogo_sync(db_session)

    await assert_version_0(db_session)

    await db_session.execute(
        "DROP TRIGGER _pogo_test_block_update ON public._pogo_migration;",
    )
    await db_session.execute("DROP FUNCTION _pogo_test_fail_update();")

    await sql.ensure_pogo_sync(db_session)

    await assert_version_2(db_session)


@pytest.mark.nosync
async def test_v0_to_v1_upgrade_with_update_publication(db_session):
    """Reproduces Google Cloud CloudSQL v0->v1 upgrade failure.

    Running pogo against a CloudSQL Postgres instance
    with a Datastream CDC publication attached:

        ERROR: cannot update table "_pogo_migration" because it does not have
        a replica identity and publishes updates
        HINT: To enable updating the table, set REPLICA IDENTITY using ALTER TABLE.
        STATEMENT: UPDATE public._pogo_migration SET schema_name = 'public';

    The error is raised by Postgres whenever a table belongs to a publication
    that publishes UPDATE and the table has no replica identity.
    https://www.postgresql.org/docs/current/logical-replication-publication.html

    CloudSQL Datastream CDC configures exactly such a publication:

        CREATE PUBLICATION ... FOR TABLE ...

    https://cloud.google.com/datastream/docs/configure-cloudsql-psql
    """
    await upgrade_to(db_session, 0)

    await db_session.execute(
        "CREATE PUBLICATION _pogo_test_pub FOR TABLE public._pogo_migration WITH (publish = 'update');",
    )

    await sql.ensure_pogo_sync(db_session)

    await assert_version_2(db_session)


async def held_locks(db_session):
    stmt = """
    SELECT count(*) FROM pg_locks
    WHERE locktype = 'advisory' AND pid = pg_backend_pid() AND objid = ($1::bigint & x'ffffffff'::bigint)
    """
    return await db_session.fetchval(stmt, sql.LOCK_ID)


@pytest.mark.parametrize(
    ("name", "expected"),
    [
        ("public", '"public"'),
        ("MySchema", '"MySchema"'),
        ('odd"name', '"odd""name"'),
    ],
)
def test_quote_identifier(name, expected):
    assert sql.quote_identifier(name) == expected


@pytest.mark.nosync
async def test_get_connection_mixed_case_schema():
    db = await sql.get_connection("", schema_name="MySchema", schema_create=True)

    await db.execute("CREATE TABLE unit_table()")

    assert await db.fetchval("SELECT to_regclass('\"MySchema\".unit_table') IS NOT NULL") is True


async def test_migration_applied_uses_clock_timestamp(db_session):
    await sql.migration_applied(db_session, "migration_one", "hash_one", schema_name="public")
    await sql.migration_applied(db_session, "migration_two", "hash_two", schema_name="public")

    applied = await db_session.fetch("SELECT applied FROM public._pogo_migration ORDER BY applied")

    assert applied[0]["applied"] < applied[1]["applied"]


class TestLock:
    async def test_held_and_released(self, db_session):
        async with sql.lock(db_session):
            assert await held_locks(db_session) == 1

        assert await held_locks(db_session) == 0

    async def test_reentrant(self, db_session):
        async with sql.lock(db_session), sql.lock(db_session):
            assert await held_locks(db_session) == 1

        assert await held_locks(db_session) == 0

    async def test_released_on_error(self, db_session):
        with pytest.raises(RuntimeError):
            async with sql.lock(db_session):
                raise RuntimeError

        assert await held_locks(db_session) == 0

    async def test_waits_for_other_session(self, db_session, postgres_dsn):
        logger = mock.Mock()
        other = await connect(postgres_dsn)
        try:
            await other.execute("SELECT pg_advisory_lock($1)", sql.LOCK_ID)

            async def locked():
                async with sql.lock(db_session, logger):
                    return True

            task = asyncio.create_task(locked())
            await asyncio.sleep(0.2)
            assert not task.done()
            assert logger.warning.call_args == mock.call("Waiting for another pogo run to release its lock.")

            await other.execute("SELECT pg_advisory_unlock($1)", sql.LOCK_ID)
            assert await asyncio.wait_for(task, timeout=5) is True
        finally:
            await other.close()

    async def test_failed_transaction_keeps_original_error(self, db_session):
        logger = mock.Mock()

        with pytest.raises(asyncpg.exceptions.UndefinedTableError):
            async with sql.lock(db_session, logger):
                await db_session.execute("SELECT * FROM missing_table")

        assert logger.warning.call_args == mock.call(
            "Could not release the pogo lock, the surrounding transaction has failed.",
        )


@pytest.mark.nosync
async def test_v1_to_v2_upgrade_keeps_existing_rows(db_session):
    await upgrade_to(db_session, 1)
    await assert_version_1(db_session)
    await db_session.execute(
        "INSERT INTO public._pogo_migration (migration_hash, migration_id, schema_name, applied) "
        "VALUES ('hash', 'migration_id', 'public', now())",
    )

    await sql.ensure_pogo_sync(db_session)

    await assert_version_2(db_session)
    rows = await db_session.fetch("SELECT migration_id, schema_name, plugin FROM public._pogo_migration")
    assert [dict(r) for r in rows] == [{"migration_id": "migration_id", "schema_name": "public", "plugin": ""}]


async def test_migration_applied_records_plugin(db_session):
    await sql.migration_applied(db_session, "migration_id", "migration_hash", schema_name="unit", plugin="plugin")

    rows = await db_session.fetch("SELECT migration_id, schema_name, plugin FROM public._pogo_migration")
    assert [dict(r) for r in rows] == [{"migration_id": "migration_id", "schema_name": "unit", "plugin": "plugin"}]


class TestSearchPath:
    async def test_switched_and_restored(self, db_session):
        await db_session.execute("SET search_path TO public")
        await sql.create_schema(db_session, schema_name="Unit")

        async with sql.search_path(db_session, "Unit"):
            assert await db_session.fetchval("SELECT current_setting('search_path')") == '"Unit"'

        assert await db_session.fetchval("SELECT current_setting('search_path')") == "public"

    async def test_none_unchanged(self, db_session):
        await db_session.execute("SET search_path TO public")

        async with sql.search_path(db_session, None):
            assert await db_session.fetchval("SELECT current_setting('search_path')") == "public"

        assert await db_session.fetchval("SELECT current_setting('search_path')") == "public"

    async def test_failed_transaction_keeps_original_error(self, db_session):
        with pytest.raises(asyncpg.exceptions.UndefinedTableError):
            async with sql.search_path(db_session, "public"):
                await db_session.execute("SELECT * FROM missing_table")


class TestReadMigrations:
    @pytest.fixture
    def plugin_migrations(self, tmp_path):
        p = tmp_path / "plugin_migrations"
        p.mkdir()
        (p / "20250101_01_abcde-plugin.sql").write_text(
            "-- plugin\n-- depends:\n-- migrate: apply\n-- migrate: rollback\n",
        )
        return p

    @pytest.fixture(autouse=True)
    def _plugins(self, monkeypatch, plugin_migrations):
        monkeypatch.setattr(
            plugins,
            "discover_migrations",
            mock.Mock(
                return_value=[
                    ("inherits", plugins.Plugin(plugin_migrations)),
                    ("owns", plugins.Plugin(plugin_migrations, schema="owned")),
                ],
            ),
        )

    async def test_plugin_schema(self, db_session, migrations):
        result = await sql.read_migrations(migrations, db_session, schema_name="host", include_plugins=True)

        assert [(m.plugin, m.schema_name) for m in result] == [("inherits", None), ("owns", "owned")]

    async def test_applied_read_from_plugin_schema(self, db_session, migrations):
        await sql.migration_applied(db_session, "20250101_01_abcde-plugin", "hash", schema_name="owned", plugin="owns")

        result = await sql.read_migrations(migrations, db_session, schema_name="host", include_plugins=True)

        assert [(m.plugin, m.applied) for m in result] == [("inherits", False), ("owns", True)]


def test_pogo_upgrades_are_contiguous():
    upgrades = sql.pogo_upgrades()

    assert [u.version for u in upgrades] == list(range(len(upgrades)))
    assert [u.name for u in upgrades[:3]] == ["initial", "schema_name", "plugin"]


@pytest.mark.nosync
async def test_ensure_pogo_sync_applies_only_newer_upgrades(db_session):
    await upgrade_to(db_session, 1)

    with mock.patch.object(sql, "apply_upgrade", wraps=sql.apply_upgrade) as apply_upgrade:
        await sql.ensure_pogo_sync(db_session)
        await sql.ensure_pogo_sync(db_session)

    assert [c.args[1].version for c in apply_upgrade.call_args_list] == [2]
    versions = await db_session.fetch("SELECT version FROM public._pogo_version ORDER BY version")
    assert [r["version"] for r in versions] == [0, 1, 2]
