import re
from pathlib import Path
from textwrap import dedent
from unittest import mock

import pytest
import sqlglot
from sqlglot import expressions as exp

from pogo_core import error, migration, squash


def test_remove_no_dependent(migration_file_factory):
    mp = migration_file_factory(
        "20210101_01_rando-commit",
        "sql",
        dedent("""
        -- commit
        -- depends:

        -- migrate: apply
        -- migrate: rollback
        """),
    )

    m = migration.Migration(mp.stem, mp, None)
    m.load()

    squash.remove(m, None)

    assert mp.exists() is False


def test_remove_with_backup(migration_file_factory):
    mp = migration_file_factory(
        "20210101_01_rando-commit",
        "sql",
        dedent("""
        -- commit
        -- depends:

        -- migrate: apply
        -- migrate: rollback
        """),
    )

    m = migration.Migration(mp.stem, mp, None)
    m.load()

    squash.remove(m, None, backup=True)

    assert mp.exists() is False
    assert Path(f"{mp}.bak").exists() is True


def test_remove_no_parent_with_dependent(migration_file_factory):
    mp = migration_file_factory(
        "20210101_01_rando-commit",
        "sql",
        dedent("""
        -- commit
        -- depends:

        -- migrate: apply
        -- migrate: rollback
        """),
    )
    mp2 = migration_file_factory(
        "20210101_02_rando-commit",
        "sql",
        dedent("""
        -- commit
        -- depends: 20210101_01_rando-commit

        -- migrate: apply
        -- migrate: rollback
        """),
    )

    m = migration.Migration(mp.stem, mp, None)
    m2 = migration.Migration(mp2.stem, mp2, None)

    m.load()
    m2.load()

    squash.remove(m, m2)

    assert m2.depends_ids == set()


def test_remove_python_no_parent_with_dependent(migration_file_factory):
    mp = migration_file_factory(
        "20210101_01_rando-migration-message",
        "py",
        dedent('''
        """
        migration message
        """
        __depends__ = []
        __transaction__ = False

        async def apply(db):
            await db.execute("CREATE TABLE table_one();")
            await db.execute("CREATE TABLE table_two();")

        async def rollback(db):
            await db.execute("DROP TABLE table_two;")
            await db.execute("DROP TABLE table_one;")
        '''),
    )
    mp2 = migration_file_factory(
        "20210101_02_rando-migration-message",
        "py",
        dedent('''
        """
        migration message
        """
        __depends__ = ["20210101_01_rando-migration-message"]
        __transaction__ = False

        async def apply(db):
            await db.execute("CREATE TABLE table_one();")
            await db.execute("CREATE TABLE table_two();")

        async def rollback(db):
            await db.execute("DROP TABLE table_two;")
            await db.execute("DROP TABLE table_one;")
        '''),
    )

    m = migration.Migration(mp.stem, mp, None)
    m2 = migration.Migration(mp2.stem, mp2, None)

    m.load()
    m2.load()

    squash.remove(m, m2)

    assert m2.depends_ids == set()


def test_remove_with_parent_with_dependent(migration_file_factory):
    mp = migration_file_factory(
        "20210101_01_rando-commit",
        "sql",
        dedent("""
        -- commit
        -- depends:

        -- migrate: apply
        -- migrate: rollback
        """),
    )
    mp2 = migration_file_factory(
        "20210101_02_rando-commit",
        "sql",
        dedent("""
        -- commit
        -- depends: 20210101_01_rando-commit

        -- migrate: apply
        -- migrate: rollback
        """),
    )
    mp3 = migration_file_factory(
        "20210101_03_rando-commit",
        "sql",
        dedent("""
        -- commit
        -- depends: 20210101_02_rando-commit

        -- migrate: apply
        -- migrate: rollback
        """),
    )

    m = migration.Migration(mp.stem, mp, None)
    m2 = migration.Migration(mp2.stem, mp2, None)
    m3 = migration.Migration(mp3.stem, mp3, None)

    m.load()
    m2.load()
    m3.load()

    squash.remove(m2, m3)

    assert m3.depends_ids == {m.id}


def test_write_short_circuits_for_file_squashed_to_self():
    latest = migration.Migration("mig-id", "path", None)
    new = squash.write({}, {}, latest, None, [latest.id])
    assert new is None


def test_squash_file_created(migration_file_factory):
    mp = migration_file_factory(
        "20210101_01_rando-commit",
        "sql",
        dedent("""
        -- commit
        -- depends:

        -- migrate: apply
        -- migrate: rollback
        """),
    )

    m = migration.Migration(mp.stem, mp, None)
    m.load()

    new = squash.write({}, {}, m, None, ["squash-1", "squash-2"])

    assert str(new.path) == f"{m.path}.squash"
    assert new.id == m.id


def test_message_maintained(migration_file_factory):
    mp = migration_file_factory(
        "20210101_01_rando-commit",
        "sql",
        dedent("""
        -- commit
        -- depends:

        -- migrate: apply
        -- migrate: rollback
        """),
    )

    m = migration.Migration(mp.stem, mp, None)
    m.load()

    new = squash.write({}, {}, m, None, ["squash-1", "squash-2"])

    content = new.path.read_text()
    assert content.startswith("-- commit")


def test_depends_updated(migration_file_factory):
    mp = migration_file_factory(
        "20210101_01_rando-commit",
        "sql",
        dedent("""
        -- commit
        -- depends:

        -- migrate: apply
        -- migrate: rollback
        """),
    )

    m = migration.Migration(mp.stem, mp, None)
    m.load()

    new = squash.write({}, {}, m, "previous-1", ["squash-1", "squash-2"])

    content = new.path.read_text()
    assert "-- depends: previous-1" in content


def test_squashed_migrations_tracked(migration_file_factory):
    mp = migration_file_factory(
        "20210101_01_rando-commit",
        "sql",
        dedent("""
        -- commit
        -- depends:

        -- migrate: apply
        -- migrate: rollback
        """),
    )

    m = migration.Migration(mp.stem, mp, None)
    m.load()

    new = squash.write({}, {}, m, "previous-1", ["squash-1", "squash-2", m.id])

    content = new.path.read_text()
    assert "-- squashed: squash-1" in content
    assert "-- squashed: squash-2" in content


def test_apply_statements_stored_in_order(migration_file_factory):
    mp = migration_file_factory(
        "20210101_01_rando-commit",
        "sql",
        dedent("""
        -- commit
        -- depends:

        -- migrate: apply
        -- migrate: rollback
        """),
    )

    m = migration.Migration(mp.stem, mp, None)
    m.load()

    apply_statements = {
        "table1": ["statement1", "statement2"],
        "table2": ["statement3", "statement4"],
    }
    new = squash.write(apply_statements, {}, m, "previous-1", ["squash-1", "squash-2", m.id])

    content = new.path.read_text()
    assert (
        dedent("""
    -- migrate: apply

    -- Squash table1 statements.

    statement1

    statement2

    -- Squash table2 statements.

    statement3

    statement4

    -- migrate: rollback
    """)
        in content
    )


def test_apply_data_statements_last(migration_file_factory):
    mp = migration_file_factory(
        "20210101_01_rando-commit",
        "sql",
        dedent("""
        -- commit
        -- depends:

        -- migrate: apply
        -- migrate: rollback
        """),
    )

    m = migration.Migration(mp.stem, mp, None)
    m.load()

    apply_statements = {
        "table1": ["statement1"],
        "__data": ["update", "insert", "delete"],
    }
    new = squash.write(apply_statements, {}, m, "previous-1", ["squash-1", "squash-2", m.id])

    content = new.path.read_text()
    assert (
        dedent("""
    -- migrate: apply

    -- Squash table1 statements.

    statement1

    -- Squash data statements.

    update

    insert

    delete

    -- migrate: rollback
    """)
        in content
    )


def test_rollback_statements_reversed_from_discovery_order(migration_file_factory):
    mp = migration_file_factory(
        "20210101_01_rando-commit",
        "sql",
        dedent("""
        -- commit
        -- depends:

        -- migrate: apply
        -- migrate: rollback
        """),
    )

    m = migration.Migration(mp.stem, mp, None)
    m.load()

    # Rollback statements are found in file order, in reverse statement order
    """
    file1:
    ALTER table2 DROP COLUMN a;
    DROP table2;
    ALTER table1 DROP COLUMN e;
    DROP table1;

    file2:
    ALTER table2 DROP COLUMN c;
    ALTER table2 DROP COLUMN d;
    ALTER table1 DROP COLUMN f;
    ALTER table1 DROP COLUMN g;
    """

    rollback_statements = {
        "table1": [
            ["DROP table1;", "ALTER table1 DROP COLUMN e;"],
            ["ALTER table1 DROP COLUMN g;", "ALTER table1 DROP COLUMN f;"],
        ],
        "table2": [
            ["DROP table2;", "ALTER table2 DROP COLUMN a;"],
            ["ALTER table2 DROP COLUMN d;", "ALTER table2 DROP COLUMN c;"],
        ],
    }
    new = squash.write({}, rollback_statements, m, "previous-1", ["squash-1", "squash-2", m.id])

    content = new.path.read_text()
    # Rolback statements should be applied last discovered to first
    assert (
        dedent("""
    -- migrate: rollback

    -- Squash table2 statements.

    ALTER table2 DROP COLUMN c;

    ALTER table2 DROP COLUMN d;

    ALTER table2 DROP COLUMN a;

    DROP table2;

    -- Squash table1 statements.

    ALTER table1 DROP COLUMN f;

    ALTER table1 DROP COLUMN g;

    ALTER table1 DROP COLUMN e;

    DROP table1;
    """)
        in content
    )


def test_rollback_data_statements_first_reversed_from_discovery_order(migration_file_factory):
    mp = migration_file_factory(
        "20210101_01_rando-commit",
        "sql",
        dedent("""
        -- commit
        -- depends:

        -- migrate: apply
        -- migrate: rollback
        """),
    )

    m = migration.Migration(mp.stem, mp, None)
    m.load()

    # Rollback statements are found in file order, in reverse statement order
    """
    file1:
    UPDATE table1;
    DELETE FROM table1;
    DROP table1;

    file2:
    INSERT INTO table1;
    """

    rollback_statements = {
        "table1": [
            ["DROP table1;"],
        ],
        "__data": [
            ["DELETE FROM table1;", "UPDATE table1;"],
            ["INSERT INTO table1;"],
        ],
    }
    new = squash.write({}, rollback_statements, m, "previous-1", ["squash-1", "squash-2", m.id])

    content = new.path.read_text()
    # Rolback statements should be applied last discovered to first
    assert (
        dedent("""
    -- migrate: rollback

    -- Squash data statements.

    INSERT INTO table1;

    UPDATE table1;

    DELETE FROM table1;

    -- Squash table1 statements.

    DROP table1;
    """)
        in content
    )


@pytest.mark.parametrize(
    ("statement", "expected_type"),
    [
        ("CREATE TABLE tbl (id INT);", "CREATE"),
        ("CREATE SCHEMA IF NOT EXISTS test;", "CREATE"),
        ("CREATE EXTENSION pgcrypto;", "CREATE"),
        ("ALTER TABLE tbl ADD COLUMN id INT;", "ALTER"),
        ("DROP TABLE tbl;", "DROP"),
        ("UPDATE tbl SET id = 1;", "UPDATE"),
        ("INSERT INTO TABLE tbl (id) VALUES (1);", "INSERT"),
        ("DELETE FROM TABLE tbl WHERE id = 1", "DELETE"),
    ],
)
def test_parse_sqlglot_type(statement, expected_type):
    parsed = squash.parse_sqlglot(statement)

    assert parsed.statement_type == expected_type


@pytest.mark.parametrize(
    ("statement", "expected_identifier"),
    [
        ("CREATE TABLE tbl (id INT);", "tbl"),
        ("CREATE TABLE IF NOT EXISTS tbl (id INT);", "tbl"),
        ("CREATE TABLE lock (id INT);", "lock"),
        ("CREATE INDEX ix_table_id ON tbl (id);", "tbl"),
        ("CREATE INDEX ix_table_id ON tbl USING btree (id);", "tbl"),
        ("CREATE INDEX IF NOT EXISTS ix_table_id ON tbl USING btree (id);", "tbl"),
        ("CREATE UNIQUE INDEX ix_table_id ON tbl USING btree (id);", "tbl"),
        ("CREATE UNIQUE INDEX IF NOT EXISTS ix_table_id ON tbl USING btree (id);", "tbl"),
        ("CREATE INDEX CONCURRENTLY ix_table_id ON tbl USING btree (id);", "tbl"),
        ("CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_table_id ON tbl USING btree (id);", "tbl"),
        ("CREATE UNIQUE INDEX CONCURRENTLY ix_table_id ON tbl USING btree (id);", "tbl"),
        ("CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS ix_table_id ON tbl USING btree (id);", "tbl"),
        ("CREATE AGGREGATE my_agg (numeric) ( SFUNC = numeric_mul, STYPE=numeric );", "my_agg"),
        ("CREATE AGGREGATE IF NOT EXISTS my_agg (numeric) ( SFUNC = numeric_mul, STYPE=numeric );", "my_agg"),
        ("CREATE TRIGGER my_trigger ON tbl;", "my_trigger"),
        ("CREATE OR REPLACE TRIGGER my_trigger ON tbl;", "my_trigger"),
        ("CREATE CONSTRAINT TRIGGER my_trigger ON tbl;", "my_trigger"),
        ("CREATE OR REPLACE CONSTRAINT TRIGGER my_trigger ON tbl;", "my_trigger"),
        ("CREATE EXTENSION pgcrypto;", "pgcrypto"),
        ("CREATE EXTENSION IF NOT EXISTS pgcrypto;", "pgcrypto"),
        ("CREATE SCHEMA test;", "test"),
        ('CREATE SCHEMA IF NOT EXISTS "test";', "test"),
        ('ALTER TABLE "lock" ADD COLUMN id INT;', "lock"),
        ('ALTER TABLE "lock" ALTER COLUMN id INT;', "lock"),
        ("DROP TABLE tbl;", "tbl"),
        ("DROP TABLE lock;", "lock"),
        ("DROP TABLE IF EXISTS tbl;", "tbl"),
        ("DROP AGGREGATE my_agg (numeric);", "my_agg"),
        ("DROP AGGREGATE IF EXISTS my_agg (numeric);", "my_agg"),
        ("DROP TRIGGER my_trigger ON tbl;", "my_trigger"),
        ("DROP TRIGGER IF EXISTS my_trigger ON tbl;", "my_trigger"),
        ("DROP EXTENSION IF EXISTS pgcrypto;", "pgcrypto"),
        ("DROP EXTENSION pgcrypto;", "pgcrypto"),
        ("DROP INDEX ix_table_id;", "ix_table_id"),
        ("DROP INDEX IF EXISTS ix_table_id;", "ix_table_id"),
        ("DROP INDEX CONCURRENTLY ix_table_id;", "ix_table_id"),
        ("DROP INDEX CONCURRENTLY IF EXISTS ix_table_id;", "ix_table_id"),
        ('DROP SCHEMA "test";', "test"),
        ('DROP SCHEMA IF EXISTS "test";', "test"),
        ("UPDATE tbl SET id = 1;", None),
        ("INSERT INTO TABLE tbl (id) VALUES (1);", None),
        ("DELETE FROM TABLE tbl WHERE id = 1", None),
    ],
)
def test_parse_sqlglot_identifier(statement, expected_identifier):
    parsed = squash.parse_sqlglot(statement)

    assert parsed.identifier == expected_identifier


@pytest.mark.parametrize(
    ("statement", "expected_identifier"),
    [
        ("CREATE TABLE tbl (id INT);", "tbl"),
        ("CREATE TABLE IF NOT EXISTS tbl (id INT);", "tbl"),
        ("CREATE INDEX ix_table_id ON tbl (id);", "tbl"),
        ("CREATE INDEX ix_table_id ON tbl USING btree (id);", "tbl"),
        ("CREATE INDEX IF NOT EXISTS ix_table_id ON tbl USING btree (id);", "tbl"),
        ("CREATE UNIQUE INDEX ix_table_id ON tbl USING btree (id);", "tbl"),
        ("CREATE UNIQUE INDEX IF NOT EXISTS ix_table_id ON tbl USING btree (id);", "tbl"),
        ("CREATE INDEX CONCURRENTLY ix_table_id ON tbl USING btree (id);", "tbl"),
        ("CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_table_id ON tbl USING btree (id);", "tbl"),
        ("CREATE UNIQUE INDEX CONCURRENTLY ix_table_id ON tbl USING btree (id);", "tbl"),
        ("CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS ix_table_id ON tbl USING btree (id);", "tbl"),
        ("CREATE AGGREGATE my_agg (numeric) ( SFUNC = numeric_mul, STYPE=numeric );", "my_agg"),
        ("CREATE AGGREGATE IF NOT EXISTS my_agg (numeric) ( SFUNC = numeric_mul, STYPE=numeric );", "my_agg"),
        ("CREATE TRIGGER my_trigger ON tbl;", "my_trigger"),
        ("CREATE OR REPLACE TRIGGER my_trigger ON tbl;", "my_trigger"),
        ("CREATE CONSTRAINT TRIGGER my_trigger ON tbl;", "my_trigger"),
        ("CREATE OR REPLACE CONSTRAINT TRIGGER my_trigger ON tbl;", "my_trigger"),
        ("CREATE EXTENSION pgcrypto;", "pgcrypto"),
        ("CREATE EXTENSION IF NOT EXISTS pgcrypto;", "pgcrypto"),
        ("CREATE SCHEMA test;", "test"),
        ('CREATE SCHEMA IF NOT EXISTS "test";', "test"),
        ('ALTER TABLE "lock" ADD COLUMN id INT;', "lock"),
        ('ALTER TABLE "lock" ALTER COLUMN id INT;', "lock"),
        ("DROP TABLE tbl;", "tbl"),
        ("DROP TABLE IF EXISTS tbl;", "tbl"),
        ("DROP AGGREGATE my_agg (numeric);", "my_agg"),
        ("DROP AGGREGATE IF EXISTS my_agg (numeric);", "my_agg"),
        ("DROP TRIGGER my_trigger ON tbl;", "my_trigger"),
        ("DROP TRIGGER IF EXISTS my_trigger ON tbl;", "my_trigger"),
        ("DROP EXTENSION IF EXISTS pgcrypto;", "pgcrypto"),
        ("DROP EXTENSION pgcrypto;", "pgcrypto"),
        ("DROP INDEX ix_table_id;", "ix_table_id"),
        ("DROP INDEX IF EXISTS ix_table_id;", "ix_table_id"),
        ("DROP INDEX CONCURRENTLY ix_table_id;", "ix_table_id"),
        ("DROP INDEX CONCURRENTLY IF EXISTS ix_table_id;", "ix_table_id"),
        ('DROP SCHEMA "test";', "test"),
        ('DROP SCHEMA IF EXISTS "test";', "test"),
        ("UPDATE tbl SET id = 1;", None),
        ("INSERT INTO TABLE tbl (id) VALUES (1);", None),
        ("DELETE FROM TABLE tbl WHERE id = 1", None),
    ],
)
def test_parse_identifier(statement, expected_identifier):
    parsed = squash.parse(statement)

    assert parsed.identifier == expected_identifier


OBJECT_STATEMENTS = [
    ("CREATE TYPE mood AS ENUM ('a');", "mood"),
    ("DROP TYPE IF EXISTS mood;", "mood"),
    ("CREATE DOMAIN positive AS int CHECK (VALUE > 0);", "positive"),
    ("ALTER DOMAIN positive SET NOT NULL;", "positive"),
    ("DROP DOMAIN IF EXISTS positive;", "positive"),
    ("CREATE SEQUENCE seq START WITH 1 INCREMENT BY 1 NO MINVALUE NO MAXVALUE CACHE 1;", "seq"),
    ("DROP SEQUENCE seq;", "seq"),
    ("CREATE OR REPLACE VIEW vw AS SELECT 1;", "vw"),
    ("DROP VIEW vw;", "vw"),
    ("CREATE FUNCTION fn() RETURNS int AS $$ SELECT 1 $$ LANGUAGE sql;", "fn"),
    (
        "CREATE OR REPLACE FUNCTION fn() RETURNS trigger AS $$ BEGIN RETURN NEW; END; $$ LANGUAGE plpgsql;",
        "fn",
    ),
    ("DROP FUNCTION fn();", "fn"),
    ("CREATE ROLE reader;", None),
]


@pytest.mark.parametrize(("statement", "expected_identifier"), OBJECT_STATEMENTS)
def test_parse_object_identifier(statement, expected_identifier):
    assert squash.parse(statement).identifier == expected_identifier


@pytest.mark.parametrize(("statement", "expected_identifier"), OBJECT_STATEMENTS)
def test_parse_sqlglot_object_identifier(statement, expected_identifier):
    assert squash.parse_sqlglot(statement).identifier == expected_identifier


def test_parse_sqlglot_without_table(monkeypatch):
    monkeypatch.setattr(
        squash.sqlglot,
        "parse_one",
        mock.Mock(return_value=exp.Create(this=exp.Identifier(this="reader"), kind="ROLE")),
    )

    assert squash.parse_sqlglot("CREATE ROLE reader;").identifier is None


def test_parse_error_is_bad_migration_error():
    assert issubclass(squash.ParseError, error.BadMigrationError)


@pytest.mark.parametrize(
    ("statement", "message"),
    [
        ("DROP TABLE;", "Expected table name but got SENTINEL. Line: 1, Column: 10"),
        ("CREATE TABLE (id int);", "Expected table name but got (. Line: 1, Column: 14"),
        ("UPDATE SET id = 1;", "Invalid expression / Unexpected token. Line: 1, Column: 15"),
        ("INSERT INTO one VALUES (1", "Expecting ). Line: 1, Column: 25"),
    ],
)
def test_parse_sqlglot_invalid_statement(statement, message):
    with pytest.raises(squash.ParseError) as e:
        squash.parse_sqlglot(statement)

    assert str(e.value) == message


def test_parse_error_message_without_details():
    # sqlglot errors raised outside the parser can carry no structured details.
    e = sqlglot.errors.ParseError("Something went wrong.\n  details")

    assert squash.parse_error_message(e) == "Something went wrong."


def _sql(depends, body="-- migrate: apply\n-- migrate: rollback\n"):
    return f"-- commit\n-- depends:{depends}\n\n{body}"


def _python(depends, body=""):
    return f'"""\nmigration message\n"""\n__depends__ = {depends}\n\nasync def apply(db): ...\n\nasync def rollback(db): ...\n{body}'


def _remove(migration_file_factory, format_, parent_content, child_content, *, grandparents=()):
    paths = [migration_file_factory(gp, "sql", _sql("")) for gp in grandparents]
    paths.append(migration_file_factory("20210101_02_rando-parent", format_, parent_content))
    paths.append(migration_file_factory("20210101_03_rando-child", format_, child_content))
    migrations = [migration.Migration(path.stem, path, None).load() for path in paths]
    parent, child = migrations[-2:]

    squash.remove(parent, child)
    return child.path.read_text(), child


def test_remove_sql_rewrites_only_depends_line(migration_file_factory):
    body = (
        "-- migrate: apply\n"
        "-- replaces 20210101_02_rando-parent\n"
        "CREATE TABLE tbl (note text DEFAULT '20210101_02_rando-parent-extra');\n"
        "-- migrate: rollback\n"
        "DROP TABLE tbl;\n"
    )

    content, child = _remove(
        migration_file_factory,
        "sql",
        _sql(" 20210101_01_rando-root"),
        _sql(" 20210101_02_rando-parent", body),
        grandparents=["20210101_01_rando-root"],
    )

    assert content == _sql(" 20210101_01_rando-root", body)
    assert child.depends_ids == {"20210101_01_rando-root"}


def test_remove_sql_multiple_parents_space_separated(migration_file_factory):
    content, child = _remove(
        migration_file_factory,
        "sql",
        _sql(" 20210101_01_rando-a 20210101_01_rando-b"),
        _sql(" 20210101_01_rando-a 20210101_02_rando-parent"),
        grandparents=["20210101_01_rando-a", "20210101_01_rando-b"],
    )

    assert "-- depends: 20210101_01_rando-a 20210101_01_rando-b\n" in content
    assert child.depends_ids == {"20210101_01_rando-a", "20210101_01_rando-b"}


def test_remove_python_rewrites_only_depends(migration_file_factory):
    body = '# was 20210101_02_rando-parent\nNOTE = "20210101_02_rando-parent"\n'

    content, child = _remove(
        migration_file_factory,
        "py",
        _python('["20210101_01_rando-a", "20210101_01_rando-b"]'),
        _python('["20210101_02_rando-parent"]', body),
        grandparents=["20210101_01_rando-a", "20210101_01_rando-b"],
    )

    assert content == _python('["20210101_01_rando-a", "20210101_01_rando-b"]', body)
    assert child.depends_ids == {"20210101_01_rando-a", "20210101_01_rando-b"}


def test_remove_python_initial(migration_file_factory):
    content, child = _remove(migration_file_factory, "py", _python("[]"), _python("['20210101_02_rando-parent']"))

    assert "__depends__ = []\n" in content
    assert child.depends_ids == set()


def test_replace_sql_dependency_missing():
    with pytest.raises(error.BadMigrationError, match=re.escape("child.sql: No '-- depends:' found.")):
        squash.replace_sql_dependency("-- migrate: apply\n", "parent", [], "child.sql")


@pytest.mark.parametrize("content", ["", "__depends__ = DEPENDS\n", "__depends__ = [unknown]\n"])
def test_replace_python_dependency_not_literal(content):
    with pytest.raises(error.BadMigrationError, match=re.escape("child.py: No literal '__depends__' list found.")):
        squash.replace_python_dependency(content, "parent", [], "child.py")


def test_parse_without_name():
    assert squash.parse("DROP TABLE;").identifier is None
