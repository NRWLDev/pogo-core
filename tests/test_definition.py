from textwrap import dedent

import pytest

from pogo_core import definition
from pogo_core.definition import AmbiguousDefinitionError, DefinitionNotFoundError, Index, _Statement
from pogo_core.migration import Migration, load_migrations


@pytest.mark.parametrize(
    ("statement", "expected"),
    [
        ("CREATE VIEW stats AS SELECT 1;", _Statement("create", ["stats"], kind="view")),
        (
            "create materialized view Public.Stats as select 1",
            _Statement("create", ["public.stats"], kind="materialized view"),
        ),
        ('CREATE OR REPLACE VIEW "Stats" AS SELECT 1', _Statement("create", ["Stats"], kind="view")),
        (
            "CREATE MATERIALIZED VIEW IF NOT EXISTS reporting.stats AS SELECT 1",
            _Statement("create", ["reporting.stats"], kind="materialized view"),
        ),
        ("CREATE INDEX ix_stats_day ON stats (day)", _Statement("create index", ["stats"], index="ix_stats_day")),
        (
            "CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS ix ON ONLY public.stats USING btree (day)",
            _Statement("create index", ["public.stats"], index="ix"),
        ),
        ("CREATE INDEX ON stats (day)", _Statement("create index", ["stats"], index=None)),
        ("DROP VIEW stats", _Statement("drop", ["stats"])),
        (
            "DROP MATERIALIZED VIEW IF EXISTS public.stats, other CASCADE",
            _Statement("drop", ["public.stats", "other"]),
        ),
        (
            "DROP INDEX CONCURRENTLY IF EXISTS ix_one, public.ix_two",
            _Statement("drop index", ["ix_one", "public.ix_two"]),
        ),
        ("-- a comment\nCREATE VIEW stats AS SELECT 1", _Statement("create", ["stats"], kind="view")),
        ("DROP VIEW", _Statement("drop", [])),
        ("DROP VIEW , stats", _Statement("drop", ["stats"])),
        ("DROP INDEX ix_one,", _Statement("drop index", ["ix_one"])),
        ("DROP VIEW public.", _Statement("drop", ["public"])),
        ("CREATE TABLE stats (day date)", None),
        ("DROP TABLE stats", None),
        ("SELECT 1", None),
        ("CREATE VIEW stats AS SELECT 'unterminated", None),
    ],
)
def test_classify(statement, expected):
    assert definition.classify(statement) == expected


@pytest.fixture
def history(migration_file_factory):
    """Write sql migrations, each depending on the previous one unless `depends` is given, and load them."""

    def factory(*migrations: tuple[str, str] | tuple[str, str, str], fmt: str = "sql") -> list[Migration]:
        previous = ""
        loaded = []
        for spec in migrations:
            mig_id, apply_sql, *depends = spec
            depends_on = depends[0] if depends else previous
            if fmt == "sql" or not mig_id.endswith("-py"):
                path = migration_file_factory(
                    mig_id,
                    "sql",
                    f"-- {mig_id}\n-- depends: {depends_on}\n\n-- migrate: apply\n{apply_sql}\n\n-- migrate: rollback\n",
                )
            else:
                path = migration_file_factory(
                    mig_id,
                    "py",
                    f'"""{mig_id}"""\n\n__depends__ = {[depends_on] if depends_on else []!r}\n\n'
                    f"async def apply(db):\n    await db.execute({apply_sql!r})\n\n\nasync def rollback(db):\n    pass\n",
                )
            loaded.append(Migration(mig_id, path, None))
            previous = mig_id
        return load_migrations(loaded)

    return factory


def test_latest_definition_with_its_indexes(history):
    migrations = history(
        (
            "20240101_01_aaaaa-create",
            "CREATE MATERIALIZED VIEW stats AS SELECT day FROM t;\nCREATE INDEX ix_day ON stats (day);",
        ),
        (
            "20240102_01_bbbbb-redefine",
            dedent("""\
            DROP INDEX ix_day;
            DROP MATERIALIZED VIEW stats;
            -- add month
            CREATE MATERIALIZED VIEW stats AS
                SELECT day, month FROM t;
            CREATE INDEX ix_day ON stats (day);"""),
        ),
        ("20240103_01_ccccc-index", "CREATE UNIQUE INDEX ix_month ON public.stats (month);"),
    )

    found = definition.find_definition(migrations, "stats")

    assert found.name == "public.stats"
    assert found.kind == "materialized view"
    assert found.migration.id == "20240102_01_bbbbb-redefine"
    assert found.statement == "CREATE MATERIALIZED VIEW stats AS\n    SELECT day, month FROM t;"
    assert found.indexes == [
        Index("ix_day", "CREATE INDEX ix_day ON stats (day);"),
        Index("ix_month", "CREATE UNIQUE INDEX ix_month ON public.stats (month);"),
    ]
    assert found.python_mentions == []


def test_dropped_indexes_left_out(history):
    migrations = history(
        ("20240101_01_aaaaa-create", "CREATE VIEW stats AS SELECT 1;\nCREATE INDEX ix_a ON stats (a);"),
        ("20240102_01_bbbbb-indexes", "CREATE INDEX ix_b ON stats (b);\nCREATE INDEX ON stats (c);"),
        ("20240103_01_ccccc-drop-index", "DROP INDEX IF EXISTS public.ix_a;"),
    )

    found = definition.find_definition(migrations, "public.stats")

    assert found.indexes == [
        Index("ix_b", "CREATE INDEX ix_b ON stats (b);"),
        Index(None, "CREATE INDEX ON stats (c);"),
    ]


def test_redefinition_forgets_old_indexes(history):
    migrations = history(
        ("20240101_01_aaaaa-create", "CREATE MATERIALIZED VIEW stats AS SELECT 1;\nCREATE INDEX ix_a ON stats (a);"),
        (
            "20240102_01_bbbbb-redefine",
            "DROP MATERIALIZED VIEW stats CASCADE;\nCREATE MATERIALIZED VIEW stats AS SELECT 2;",
        ),
    )

    assert definition.find_definition(migrations, "stats").indexes == []


def test_other_objects_and_schemas_ignored(history):
    migrations = history(
        (
            "20240101_01_aaaaa-create",
            dedent("""\
            CREATE VIEW stats AS SELECT 1;
            CREATE VIEW reporting.stats AS SELECT 2;
            CREATE INDEX ix_other ON other (a);
            CREATE TABLE stats_history (a int);"""),
        ),
    )

    assert definition.find_definition(migrations, "stats").statement == "CREATE VIEW stats AS SELECT 1;"
    assert (
        definition.find_definition(migrations, "reporting.stats").statement
        == "CREATE VIEW reporting.stats AS SELECT 2;"
    )
    assert (
        definition.find_definition(migrations, "stats", schema_name="reporting").statement
        == "CREATE VIEW reporting.stats AS SELECT 2;"
    )


def test_quoted_names(history):
    migrations = history(("20240101_01_aaaaa-create", 'CREATE MATERIALIZED VIEW "traded_asset" AS SELECT 1;'))

    assert definition.find_definition(migrations, "Traded_Asset").kind == "materialized view"
    with pytest.raises(DefinitionNotFoundError):
        definition.find_definition(migrations, '"Traded_Asset"')


def test_rollback_sections_ignored(migration_file_factory):
    path = migration_file_factory(
        "20240101_01_aaaaa-create",
        "sql",
        "-- create\n-- depends:\n\n-- migrate: apply\nSELECT 1;\n\n-- migrate: rollback\nCREATE VIEW stats AS SELECT 1;\n",
    )

    with pytest.raises(DefinitionNotFoundError, match=r"No migration creates public.stats."):
        definition.find_definition(load_migrations([Migration(path.stem, path, None)]), "stats")


def test_dropped(history):
    migrations = history(
        ("20240101_01_aaaaa-create", "CREATE VIEW stats AS SELECT 1;"),
        ("20240102_01_bbbbb-drop", "DROP VIEW stats;"),
    )

    with pytest.raises(DefinitionNotFoundError, match=r"public.stats was dropped in 20240102_01_bbbbb-drop."):
        definition.find_definition(migrations, "stats")


def test_python_migrations_mentioning_it_reported(history):
    migrations = history(
        ("20240101_01_aaaaa-before-py", "REFRESH MATERIALIZED VIEW stats"),
        ("20240101_02_aaaaa-create", "CREATE MATERIALIZED VIEW stats AS SELECT 1;"),
        ("20240102_01_bbbbb-refresh-py", "REFRESH MATERIALIZED VIEW stats"),
        ("20240102_02_bbbbb-unrelated-py", "REFRESH MATERIALIZED VIEW stats_history"),
        fmt="py",
    )

    found = definition.find_definition(migrations, "stats")

    assert [m.id for m in found.python_mentions] == ["20240102_01_bbbbb-refresh-py"]


def test_redefinition_forgets_earlier_python_mentions(history):
    migrations = history(
        ("20240101_01_aaaaa-create", "CREATE VIEW stats AS SELECT 1;"),
        ("20240102_01_bbbbb-touch-py", "SELECT * FROM stats"),
        ("20240103_01_ccccc-redefine", "DROP VIEW stats;\nCREATE VIEW stats AS SELECT 2;"),
        fmt="py",
    )

    assert definition.find_definition(migrations, "stats").python_mentions == []


def test_definitions_not_depending_on_each_other(history):
    migrations = history(
        ("20240101_01_aaaaa-base", "SELECT 1;"),
        ("20240102_01_bbbbb-one", "CREATE OR REPLACE VIEW stats AS SELECT 1;", "20240101_01_aaaaa-base"),
        ("20240102_02_ccccc-two", "CREATE OR REPLACE VIEW stats AS SELECT 2;", "20240101_01_aaaaa-base"),
    )

    with pytest.raises(AmbiguousDefinitionError) as e:
        definition.find_definition(migrations, "stats")

    latest, other = (migrations[-1].id, migrations[-2].id)
    assert str(e.value) == (
        f"public.stats is defined in {latest} and in {other}, which {latest} doesn't depend on. "
        "Migrations that redefine the same object must depend on each other: fix their dependencies first."
    )


def test_definitions_depending_on_each_other_indirectly(history):
    migrations = history(
        ("20240101_01_aaaaa-create", "CREATE VIEW stats AS SELECT 1;"),
        ("20240102_01_bbbbb-other", "SELECT 1;"),
        ("20240103_01_ccccc-redefine", "DROP VIEW stats;\nCREATE VIEW stats AS SELECT 2;"),
    )

    assert definition.find_definition(migrations, "stats").migration.id == "20240103_01_ccccc-redefine"


def test_definitions_in_a_diamond(history):
    migrations = history(
        ("20240101_01_aaaaa-create", "CREATE VIEW stats AS SELECT 1;"),
        ("20240102_01_bbbbb-left", "SELECT 1;", "20240101_01_aaaaa-create"),
        ("20240102_02_ccccc-right", "SELECT 2;", "20240101_01_aaaaa-create"),
    )
    path = migrations[0].path.with_name("20240103_01_ddddd-redefine.sql")
    path.write_text(
        "-- redefine\n-- depends: 20240102_01_bbbbb-left 20240102_02_ccccc-right\n\n"
        "-- migrate: apply\nDROP VIEW stats;\nCREATE VIEW stats AS SELECT 2;\n\n-- migrate: rollback\n",
    )
    migrations = load_migrations([*migrations, Migration(path.stem, path, None)])

    assert definition.find_definition(migrations, "stats").migration.id == "20240103_01_ddddd-redefine"


def test_dropped_definition_with_its_indexes(history):
    migrations = history(
        ("20240101_01_aaaaa-create", "CREATE MATERIALIZED VIEW stats AS SELECT 1;\nCREATE INDEX ix_a ON stats (a);"),
        ("20240102_01_bbbbb-redefine", "DROP MATERIALIZED VIEW stats;\nCREATE MATERIALIZED VIEW stats AS SELECT 2;"),
        ("20240103_01_ccccc-indexes", "CREATE INDEX ix_b ON stats (b);\nCREATE INDEX ix_c ON stats (c);"),
        ("20240104_01_ddddd-drop-index", "DROP INDEX ix_c;"),
        ("20240105_01_eeeee-drop", "DROP INDEX ix_b;\nDROP MATERIALIZED VIEW stats;"),
        ("20240106_01_fffff-drop-again", "DROP MATERIALIZED VIEW IF EXISTS stats;"),
    )

    found = definition.find_dropped_definition(migrations, "stats")

    assert found.name == "public.stats"
    assert found.kind == "materialized view"
    assert found.migration.id == "20240102_01_bbbbb-redefine"
    assert found.statement == "CREATE MATERIALIZED VIEW stats AS SELECT 2;"
    assert found.indexes == [Index("ix_b", "CREATE INDEX ix_b ON stats (b);")]
    assert found.python_mentions == []
    assert found.dropped_in.id == "20240106_01_fffff-drop-again"


def test_dropped_definition_not_dropped(history):
    migrations = history(
        ("20240101_01_aaaaa-create", "CREATE VIEW stats AS SELECT 1;"),
        ("20240102_01_bbbbb-drop", "DROP VIEW stats;"),
        ("20240103_01_ccccc-restore", "CREATE VIEW stats AS SELECT 2;"),
    )

    with pytest.raises(
        DefinitionNotFoundError,
        match=r"public.stats was not dropped: it is defined in 20240103_01_ccccc-restore.",
    ):
        definition.find_dropped_definition(migrations, "stats")


def test_dropped_definition_never_created(history):
    migrations = history(("20240101_01_aaaaa-drop", "DROP VIEW IF EXISTS stats;"))

    with pytest.raises(DefinitionNotFoundError, match=r"No migration creates public.stats."):
        definition.find_dropped_definition(migrations, "stats")


def test_dropped_definition_python_mentions_reported(history):
    migrations = history(
        ("20240101_01_aaaaa-create", "CREATE VIEW stats AS SELECT 1;"),
        ("20240102_01_bbbbb-touch-py", "SELECT * FROM stats"),
        ("20240103_01_ccccc-drop", "DROP VIEW stats;"),
        ("20240104_01_ddddd-recreate-py", "CREATE VIEW stats AS SELECT 2"),
        fmt="py",
    )

    found = definition.find_dropped_definition(migrations, "stats")

    assert [m.id for m in found.python_mentions] == ["20240102_01_bbbbb-touch-py", "20240104_01_ddddd-recreate-py"]


def test_dropped_definitions_not_depending_on_each_other(history):
    migrations = history(
        ("20240101_01_aaaaa-base", "SELECT 1;"),
        ("20240102_01_bbbbb-one", "CREATE OR REPLACE VIEW stats AS SELECT 1;", "20240101_01_aaaaa-base"),
        ("20240102_02_ccccc-two", "CREATE OR REPLACE VIEW stats AS SELECT 2;", "20240101_01_aaaaa-base"),
        ("20240103_01_ddddd-drop", "DROP VIEW stats;", "20240102_02_ccccc-two"),
    )

    with pytest.raises(AmbiguousDefinitionError, match=r"public.stats is defined in 20240102_02_ccccc-two and in"):
        definition.find_dropped_definition(migrations, "stats")


def test_unnamed_indexes_all_kept(history):
    migrations = history(
        ("20240101_01_aaaaa-create", "CREATE VIEW stats AS SELECT 1;\nCREATE INDEX ON stats (a);"),
        ("20240102_01_bbbbb-index", "CREATE INDEX ON stats (b);"),
    )

    assert definition.find_definition(migrations, "stats").indexes == [
        Index(None, "CREATE INDEX ON stats (a);"),
        Index(None, "CREATE INDEX ON stats (b);"),
    ]


def test_recreated_index_replaces_the_old_one(history):
    migrations = history(
        ("20240101_01_aaaaa-create", "CREATE VIEW stats AS SELECT 1;\nCREATE INDEX ix_a ON stats (a);"),
        ("20240102_01_bbbbb-index", "CREATE INDEX ix_b ON stats (b);"),
        ("20240103_01_ccccc-reindex", "DROP INDEX ix_a;\nCREATE INDEX ix_a ON stats (a, b);"),
    )

    assert definition.find_definition(migrations, "stats").indexes == [
        Index("ix_b", "CREATE INDEX ix_b ON stats (b);"),
        Index("ix_a", "CREATE INDEX ix_a ON stats (a, b);"),
    ]
