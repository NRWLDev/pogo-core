import asyncio
import sys
from importlib.metadata import EntryPoint
from unittest import mock

import pytest
from asyncpg import connect

from pogo_core import error
from pogo_core.migration import Migration
from pogo_core.util import migrate, plugins, sql


@pytest.fixture
def plugin_schema():
    return None


@pytest.fixture
def package(cwd, plugin_schema, monkeypatch):
    p = cwd / "package"
    p.mkdir()

    with (p / "pogo.py").open("w") as f:
        f.write(f"""
from pathlib import Path

from pogo_core.util.plugins import Plugin

plugin = Plugin(Path(__file__).parent / "migrations", schema={plugin_schema!r})
""")

    monkeypatch.syspath_prepend(str(cwd))
    # Each test writes its own package, drop any imported by an earlier test.
    for name in ("package", "package.pogo"):
        monkeypatch.delitem(sys.modules, name, raising=False)
    return p


@pytest.fixture
def _plugin_entry_point(monkeypatch):
    monkeypatch.setattr(
        plugins,
        "entry_points",
        mock.Mock(return_value=[EntryPoint(name="name", group=None, value="package.pogo")]),
    )


@pytest.fixture
def package_migrations(package):
    p = package / "migrations"
    p.mkdir()

    return p


@pytest.fixture
def _package_migration_one(package_migrations):
    p = package_migrations / "20250317_01_abcde-initial-migration.sql"

    with p.open("w") as f:
        f.write("""
-- initial migration
-- depends:

-- migrate: apply
CREATE TABLE package_table_one();

-- migrate: rollback
DROP TABLE package_table_one;
""")


@pytest.fixture
def _migration_one(migrations):
    p = migrations / "20240317_01_abcde-initial-migration.sql"

    with p.open("w") as f:
        f.write("""
-- initial migration
-- depends:

-- migrate: apply
CREATE TABLE table_one();

-- migrate: rollback
DROP TABLE table_one;
""")


@pytest.fixture
def _migration_two(migrations, _migration_one):
    p = migrations / "20240317_02_12345-second-migration.sql"

    with p.open("w") as f:
        f.write("""
-- second migration
-- depends: 20240317_01_abcde-initial-migration
-- transaction: false

-- migrate: apply
CREATE TABLE table_two();

-- Auto generated
-- From psql

-- migrate: rollback

-- Auto generated
-- From psql
DROP TABLE table_two;
""")


@pytest.fixture
def _broken_apply(migrations, _migration_two):
    p = migrations / "20240318_01_12345-broken-apply.sql"

    with p.open("w") as f:
        f.write("""
-- broker migration
-- depends: 20240317_02_12345-second-migration

-- migrate: apply
CREATE TABLE table_three;

-- migrate: rollback
DROP TABLE table_two;
""")


@pytest.fixture
def _broken_rollback(migrations, _migration_two):
    p = migrations / "20240318_01_12345-broken-rollback.sql"

    with p.open("w") as f:
        f.write("""
-- broker migration
-- depends: 20240317_02_12345-second-migration

-- migrate: apply
CREATE TABLE table_three();

-- migrate: rollback
DROP TABLE table_four;
""")


class Base:
    async def assert_tables(self, db_session, tables):
        stmt = """
        SELECT schemaname, tablename
        FROM pg_tables
        WHERE  schemaname = 'public' or schemaname = 'pogo'
        ORDER BY schemaname, tablename
        """
        results = await db_session.fetch(stmt)

        assert [f"{r['schemaname']}.{r['tablename']}" for r in results] == tables


@pytest.fixture(autouse=True)
def connect_patch_(db_session, monkeypatch):
    monkeypatch.setattr(sql.asyncpg, "connect", mock.AsyncMock(return_value=db_session))


class TestApply(Base):
    @pytest.mark.usefixtures("migrations")
    async def test_no_migrations_applies_pogo_tables(self, migrations, db_session):
        await migrate.apply(db_session, migrations, schema_name="public")

        await self.assert_tables(db_session, ["public._pogo_migration", "public._pogo_version"])

    @pytest.mark.usefixtures("_migration_two")
    async def test_migrations_applied(self, migrations, db_session):
        await migrate.apply(db_session, migrations, schema_name="public")

        await self.assert_tables(
            db_session,
            ["public._pogo_migration", "public._pogo_version", "public.table_one", "public.table_two"],
        )

    @pytest.mark.usefixtures("_migration_two")
    async def test_already_applied_skips(self, migrations, db_session):
        await migrate.apply(db_session, migrations, schema_name="public")
        await migrate.apply(db_session, migrations, schema_name="public")

        await self.assert_tables(
            db_session,
            ["public._pogo_migration", "public._pogo_version", "public.table_one", "public.table_two"],
        )

    @pytest.mark.usefixtures("_migration_two")
    async def test_apply_multiple_schemas(self, migrations, db_session):
        await migrate.apply(db_session, migrations, schema_name="public")
        db_session = await sql.get_connection("", schema_name="pogo", schema_create=True)
        await migrate.apply(db_session, migrations, schema_name="pogo")

        await self.assert_tables(
            db_session,
            [
                "pogo.table_one",
                "pogo.table_two",
                "public._pogo_migration",
                "public._pogo_version",
                "public.table_one",
                "public.table_two",
            ],
        )

    @pytest.mark.usefixtures("_migration_two")
    async def test_migrations_loaded_once(self, migrations, db_session):
        with mock.patch.object(Migration, "load", autospec=True, side_effect=Migration.load) as load:
            await migrate.apply(db_session, migrations, schema_name="public")

        assert sorted(call.args[0].id for call in load.call_args_list) == [
            "20240317_01_abcde-initial-migration",
            "20240317_02_12345-second-migration",
        ]

    @pytest.mark.usefixtures("_migration_two")
    async def test_waits_for_lock(self, migrations, db_session, postgres_dsn):
        other = await connect(postgres_dsn)
        try:
            await other.execute("SELECT pg_advisory_lock($1)", sql.LOCK_ID)
            task = asyncio.create_task(migrate.apply(db_session, migrations, schema_name="public"))
            await asyncio.sleep(0.2)
            assert not task.done()

            await other.execute("SELECT pg_advisory_unlock($1)", sql.LOCK_ID)
            await asyncio.wait_for(task, timeout=5)
        finally:
            await other.close()

        await self.assert_tables(
            db_session,
            ["public._pogo_migration", "public._pogo_version", "public.table_one", "public.table_two"],
        )

    @pytest.mark.usefixtures("_broken_apply")
    async def test_broken_migration_not_applied(self, migrations, db_session):
        with pytest.raises(error.BadMigrationError) as e:
            await migrate.apply(db_session, migrations, schema_name="public")

        await self.assert_tables(
            db_session,
            ["public._pogo_migration", "public._pogo_version", "public.table_one", "public.table_two"],
        )
        assert str(e.value) == "Failed to apply 20240318_01_12345-broken-apply"

    @pytest.mark.usefixtures("_migration_two", "_package_migration_one", "_plugin_entry_point")
    async def test_package_migrations_applied(self, migrations, db_session):
        await migrate.apply(db_session, migrations, schema_name="public", include_plugins=True)

        await self.assert_tables(
            db_session,
            [
                "public._pogo_migration",
                "public._pogo_version",
                "public.package_table_one",
                "public.table_one",
                "public.table_two",
            ],
        )

    @pytest.mark.usefixtures("_migration_two")
    async def test_migrations_recorded_without_plugin(self, migrations, db_session):
        await migrate.apply(db_session, migrations, schema_name="public")

        stmt = "SELECT migration_id, schema_name, plugin FROM public._pogo_migration ORDER BY migration_id"
        assert [tuple(r) for r in await db_session.fetch(stmt)] == [
            ("20240317_01_abcde-initial-migration", "public", ""),
            ("20240317_02_12345-second-migration", "public", ""),
        ]

    @pytest.mark.usefixtures("_package_migration_one")
    async def test_plugin_migrations_applied_directly_recorded_with_plugin(self, package_migrations, db_session):
        # A plugin's own runner: its migrations directory, its plugin name, no plugin discovery.
        await migrate.apply(db_session, package_migrations, schema_name="public", plugin="name")
        await migrate.apply(db_session, package_migrations, schema_name="public", plugin="name")

        stmt = "SELECT migration_id, schema_name, plugin FROM public._pogo_migration ORDER BY migration_id"
        assert [tuple(r) for r in await db_session.fetch(stmt)] == [
            ("20250317_01_abcde-initial-migration", "public", "name"),
        ]

    @pytest.mark.usefixtures("_migration_two", "_package_migration_one", "_plugin_entry_point")
    async def test_plugin_names_discovered_plugins_unchanged(self, migrations, db_session):
        await migrate.apply(db_session, migrations, schema_name="public", include_plugins=True, plugin="host")

        stmt = "SELECT migration_id, plugin FROM public._pogo_migration ORDER BY migration_id"
        assert [tuple(r) for r in await db_session.fetch(stmt)] == [
            ("20240317_01_abcde-initial-migration", "host"),
            ("20240317_02_12345-second-migration", "host"),
            ("20250317_01_abcde-initial-migration", "name"),
        ]


class TestRollback(Base):
    @pytest.mark.usefixtures("migrations")
    async def test_no_migrations_applies_pogo_tables(self, migrations, db_session):
        await migrate.rollback(db_session, migrations, schema_name="public")

        await self.assert_tables(db_session, ["public._pogo_migration", "public._pogo_version"])

    @pytest.mark.usefixtures("_migration_two")
    async def test_latest_removed(self, migrations, db_session):
        await migrate.apply(db_session, migrations, schema_name="public")
        await migrate.rollback(db_session, migrations, schema_name="public", count=1)

        await self.assert_tables(db_session, ["public._pogo_migration", "public._pogo_version", "public.table_one"])

    @pytest.mark.usefixtures("_migration_two")
    async def test_all_removed(self, migrations, db_session):
        await migrate.apply(db_session, migrations, schema_name="public")
        await migrate.rollback(db_session, migrations, schema_name="public")

        await self.assert_tables(db_session, ["public._pogo_migration", "public._pogo_version"])

    @pytest.mark.usefixtures("_migration_two")
    async def test_only_specified_schema_rolledback(self, migrations, db_session):
        await migrate.apply(db_session, migrations, schema_name="public")
        db_session = await sql.get_connection("", schema_name="pogo", schema_create=True)
        await migrate.apply(db_session, migrations, schema_name="pogo")

        await migrate.rollback(db_session, migrations, schema_name="pogo", count=1)

        await self.assert_tables(
            db_session,
            [
                "pogo.table_one",
                "public._pogo_migration",
                "public._pogo_version",
                "public.table_one",
                "public.table_two",
            ],
        )

    @pytest.mark.usefixtures("_migration_two")
    async def test_migrations_loaded_once(self, migrations, db_session):
        await migrate.apply(db_session, migrations, schema_name="public")

        with mock.patch.object(Migration, "load", autospec=True, side_effect=Migration.load) as load:
            await migrate.rollback(db_session, migrations, schema_name="public")

        assert sorted(call.args[0].id for call in load.call_args_list) == [
            "20240317_01_abcde-initial-migration",
            "20240317_02_12345-second-migration",
        ]

    @pytest.mark.usefixtures("_broken_rollback")
    async def test_broken_rollback_rollsback(self, migrations, db_session):
        await migrate.apply(db_session, migrations, schema_name="public")
        with pytest.raises(error.BadMigrationError) as e:
            await migrate.rollback(db_session, migrations, schema_name="public", count=1)

        await self.assert_tables(
            db_session,
            [
                "public._pogo_migration",
                "public._pogo_version",
                "public.table_one",
                "public.table_three",
                "public.table_two",
            ],
        )
        assert str(e.value) == "Failed to rollback 20240318_01_12345-broken-rollback"


@pytest.mark.parametrize("plugin_schema", [None, "Plugin"])
@pytest.mark.usefixtures("_migration_one", "_package_migration_one", "_plugin_entry_point")
class TestRollbackOrder:
    """Migrations that don't depend on each other are rolled back latest applied first, whatever their sort order."""

    async def tables(self, db_session):
        stmt = """
        SELECT tablename
        FROM pg_tables
        WHERE schemaname IN ('public', 'Plugin') AND tablename NOT LIKE '\\_pogo%'
        ORDER BY tablename
        """
        return [r["tablename"] for r in await db_session.fetch(stmt)]

    def write_migration_two(self, migrations):
        (migrations / "20240317_02_12345-second-migration.sql").write_text(
            "-- second migration\n-- depends: 20240317_01_abcde-initial-migration\n\n"
            "-- migrate: apply\nCREATE TABLE table_two();\n\n-- migrate: rollback\nDROP TABLE table_two;\n",
        )

    async def test_project_migration_applied_after_plugin_rolled_back_first(self, migrations, db_session):
        await migrate.apply(db_session, migrations, schema_name="public", include_plugins=True)
        self.write_migration_two(migrations)
        await migrate.apply(db_session, migrations, schema_name="public", include_plugins=True)

        await migrate.rollback(db_session, migrations, schema_name="public", count=1, include_plugins=True)

        assert await self.tables(db_session) == ["package_table_one", "table_one"]

    async def test_plugin_migration_applied_after_project_rolled_back_first(self, migrations, db_session):
        self.write_migration_two(migrations)
        await migrate.apply(db_session, migrations, schema_name="public")
        await migrate.apply(db_session, migrations, schema_name="public", include_plugins=True)

        await migrate.rollback(db_session, migrations, schema_name="public", count=2, include_plugins=True)

        assert await self.tables(db_session) == ["table_one"]

    async def test_dependency_applied_after_its_dependent_refused(self, migrations, db_session):
        self.write_migration_two(migrations)
        await migrate.apply(db_session, migrations, schema_name="public", include_plugins=True)
        # Recorded out of dependency order, as marking migrations by hand can leave them.
        await db_session.execute(
            "UPDATE public._pogo_migration SET applied = clock_timestamp() "
            "WHERE migration_id = '20240317_01_abcde-initial-migration'",
        )
        await db_session.execute(
            "UPDATE public._pogo_migration SET applied = clock_timestamp() WHERE plugin = 'name'",
        )

        with pytest.raises(error.BadMigrationError) as e:
            await migrate.rollback(db_session, migrations, schema_name="public", count=2, include_plugins=True)

        assert str(e.value) == (
            "Can't roll back 20240317_01_abcde-initial-migration while 20240317_02_12345-second-migration, which "
            "depends on it, is applied: the recorded application order disagrees with the migration dependencies."
        )
        # The plugin migration, applied last and rolled back first, is kept too.
        assert await self.tables(db_session) == ["package_table_one", "table_one", "table_two"]


@pytest.mark.parametrize("plugin_schema", ["Plugin"])
@pytest.mark.usefixtures("_migration_two", "_package_migration_one", "_plugin_entry_point")
class TestPluginSchema:
    async def tables(self, db_session):
        stmt = """
        SELECT schemaname, tablename
        FROM pg_tables
        WHERE schemaname IN ('public', 'Plugin')
        ORDER BY schemaname, tablename
        """
        return [f"{r['schemaname']}.{r['tablename']}" for r in await db_session.fetch(stmt)]

    async def recorded(self, db_session):
        stmt = "SELECT migration_id, schema_name, plugin FROM public._pogo_migration ORDER BY migration_id"
        return [tuple(r) for r in await db_session.fetch(stmt)]

    async def test_applied_in_plugin_schema(self, migrations, db_session):
        await db_session.execute("SET search_path TO public")

        await migrate.apply(db_session, migrations, schema_name="public", include_plugins=True)
        await migrate.apply(db_session, migrations, schema_name="public", include_plugins=True)

        assert await self.tables(db_session) == [
            "Plugin.package_table_one",
            "public._pogo_migration",
            "public._pogo_version",
            "public.table_one",
            "public.table_two",
        ]
        assert await self.recorded(db_session) == [
            ("20240317_01_abcde-initial-migration", "public", ""),
            ("20240317_02_12345-second-migration", "public", ""),
            ("20250317_01_abcde-initial-migration", "Plugin", "name"),
        ]
        assert await db_session.fetchval("SELECT current_setting('search_path')") == "public"

    async def test_rolled_back_from_plugin_schema(self, migrations, db_session):
        await db_session.execute("SET search_path TO public")
        await migrate.apply(db_session, migrations, schema_name="public", include_plugins=True)

        await migrate.rollback(db_session, migrations, schema_name="public", include_plugins=True)

        assert await self.tables(db_session) == ["public._pogo_migration", "public._pogo_version"]
        assert await self.recorded(db_session) == []
        assert await db_session.fetchval("SELECT current_setting('search_path')") == "public"
