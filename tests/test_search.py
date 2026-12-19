import re
from textwrap import dedent

import pytest

from pogo_core import search
from pogo_core.migration import Migration
from pogo_core.search import Match


@pytest.fixture
def stats(migration_file_factory):
    """A materialized view redefinition: the current definition is in the rollback."""
    path = migration_file_factory(
        "20240102_01_abcde-project-stats-by-month",
        "sql",
        dedent("""\
        -- project stats by month
        -- depends: 20240101_01_abcde-create-project-stats

        -- migrate: apply
        DROP MATERIALIZED VIEW project_stats;
        CREATE MATERIALIZED VIEW project_stats AS SELECT day, month FROM project;
        CREATE INDEX ix_project_stats_day ON project_stats (day);

        -- migrate: rollback
        DROP MATERIALIZED VIEW project_stats;
        CREATE MATERIALIZED VIEW project_stats AS SELECT day FROM project;
        """),
    )
    return Migration(path.stem, path, None)


@pytest.fixture
def created(migration_file_factory):
    path = migration_file_factory(
        "20240101_01_abcde-create-project-stats",
        "sql",
        dedent("""\
        -- create project stats
        -- depends:

        -- migrate: apply
        CREATE MATERIALIZED VIEW project_stats AS SELECT day FROM project;

        -- migrate: rollback
        DROP MATERIALIZED VIEW project_stats;
        """),
    )
    return Migration(path.stem, path, None)


@pytest.fixture
def python_migration(migration_file_factory):
    path = migration_file_factory(
        "20240103_01_abcde-refresh-stats",
        "py",
        dedent('''\
        """refresh project stats"""

        __depends__ = ["20240102_01_abcde-project-stats-by-month"]


        async def apply(db):
            await db.execute("REFRESH MATERIALIZED VIEW project_stats")


        async def rollback(db):
            pass
        '''),
    )
    return Migration(path.stem, path, None)


def test_matches_in_both_sections(stats):
    results = search.search([stats], "project_stats")

    assert len(results) == 1
    assert results[0].migration is stats
    assert results[0].matches == [
        Match(5, "DROP MATERIALIZED VIEW project_stats;", "apply"),
        Match(6, "CREATE MATERIALIZED VIEW project_stats AS SELECT day, month FROM project;", "apply"),
        Match(7, "CREATE INDEX ix_project_stats_day ON project_stats (day);", "apply"),
        Match(10, "DROP MATERIALIZED VIEW project_stats;", "rollback"),
        Match(11, "CREATE MATERIALIZED VIEW project_stats AS SELECT day FROM project;", "rollback"),
    ]


def test_header_and_markers_not_searched(stats):
    # "project stats by month" is the message, and "migrate" only appears in the markers.
    assert search.search([stats], "by month") == []
    assert search.search([stats], "migrate") == []


def test_python_migration_searched_as_text(python_migration):
    results = search.search([python_migration], "project_stats")

    assert results[0].matches == [Match(7, '    await db.execute("REFRESH MATERIALIZED VIEW project_stats")', None)]


def test_python_migration_has_no_header_to_skip(python_migration):
    results = search.search([python_migration], "project-stats-by-month")

    assert results[0].matches == [Match(3, '__depends__ = ["20240102_01_abcde-project-stats-by-month"]', None)]


def test_order_kept_and_migrations_without_matches_left_out(created, stats, python_migration):
    results = search.search([stats, python_migration, created], "SELECT day FROM")

    assert [r.migration for r in results] == [stats, created]


def test_case_sensitive_by_default(stats):
    assert search.search([stats], "create materialized view") == []
    assert [m.line_number for m in search.search([stats], "create materialized view", ignore_case=True)[0].matches] == [
        6,
        11,
    ]


def test_plain_text_is_not_a_regex(stats):
    assert search.search([stats], "ix_.*_day") == []
    assert search.search([stats], "(day)")[0].matches == [
        Match(7, "CREATE INDEX ix_project_stats_day ON project_stats (day);", "apply"),
    ]


def test_regex(stats):
    results = search.search([stats], r"ix_\w+_day", regex=True)

    assert results[0].matches == [Match(7, "CREATE INDEX ix_project_stats_day ON project_stats (day);", "apply")]


def test_invalid_regex(stats):
    with pytest.raises(re.error):
        search.search([stats], "(day", regex=True)


def test_lines_with_sections(created):
    assert list(search.lines(created)) == [
        (5, "CREATE MATERIALIZED VIEW project_stats AS SELECT day FROM project;", "apply"),
        (6, "", "apply"),
        (8, "DROP MATERIALIZED VIEW project_stats;", "rollback"),
    ]
