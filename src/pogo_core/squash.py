from __future__ import annotations

import ast
import logging
import re
import typing as t
from dataclasses import dataclass
from pathlib import Path
from textwrap import dedent

import sqlglot
import sqlparse
from sqlglot import expressions as exp

from pogo_core.error import BadMigrationError
from pogo_core.migration import Migration

if t.TYPE_CHECKING:
    from pogo_core.types import Logger

logger_ = logging.getLogger(__name__)


squash_sql_template: str = dedent(
    """\
    --{message}
    -- depends:{depends}

    -- squashed: {squashed}

    -- migrate: apply

    {apply}

    -- migrate: rollback

    {rollback}
    """,
)


SQL_DEPENDS = re.compile(r"^-- depends:(?P<ids>.*)$", re.MULTILINE)
PYTHON_DEPENDS = re.compile(r"^__depends__\s*=\s*(?P<ids>\[[^\]]*\])", re.MULTILINE)


def _replaced(ids: list[str], current: str, replacement: list[str]) -> list[str]:
    """Replace `current` in `ids` with `replacement`, keeping order and dropping duplicates."""
    new_ids = [r for id_ in ids for r in (replacement if id_ == current else [id_])]
    return list(dict.fromkeys(new_ids))


def replace_sql_dependency(content: str, current: str, replacement: list[str], name: str) -> str:
    """Replace the `current` id in a sql migration's `-- depends:` line."""
    m = SQL_DEPENDS.search(content)
    if m is None:
        msg = f"{name}: No '-- depends:' found."
        raise BadMigrationError(msg)

    ids = _replaced(m["ids"].split(), current, replacement)
    line = " ".join(["-- depends:", *ids])
    return content[: m.start()] + line + content[m.end() :]


def replace_python_dependency(content: str, current: str, replacement: list[str], name: str) -> str:
    """Replace the `current` id in a python migration's `__depends__` list."""
    m = PYTHON_DEPENDS.search(content)
    try:
        ids = ast.literal_eval(m["ids"]) if m else None
    except (ValueError, SyntaxError):
        ids = None
    if m is None or not isinstance(ids, list):
        msg = f"{name}: No literal '__depends__' list found."
        raise BadMigrationError(msg)

    ids = _replaced(ids, current, replacement)
    line = "__depends__ = [{}]".format(", ".join(f'"{id_}"' for id_ in ids))
    return content[: m.start()] + line + content[m.end() :]


def remove(
    current: Migration,
    dependent: Migration | None,
    logger: Logger | None = None,
    *,
    backup: bool = False,
) -> None:
    logger = logger or logger_

    logger.warning("Removing %s", current.id)
    if dependent:
        content = dependent.path.read_text()
        replacement = sorted(current.depends_ids)
        rewrite = replace_sql_dependency if dependent.is_sql else replace_python_dependency
        dependent.path.write_text(rewrite(content, current.id, replacement, dependent.path.name))
        dependent.load()
    if backup:
        current.path.rename(f"{current.path}.bak")
    else:
        current.path.unlink()


def write(
    apply_statements: dict[str, list[str]],
    rollback_statements: dict[str, list[list[str]]],
    latest: Migration,
    depends: str | None,
    squashed: list[str],
) -> Migration | None:
    if squashed[0] == latest.id:
        return None

    path = Path(f"{latest.path}.squash")
    template = squash_sql_template
    depends = f" {depends}" if depends else ""
    message = f" {latest.message}"
    # add comment for which migrations were squashed in
    squashed_comment = "\n-- squashed: ".join(squashed[:-1])

    apply = []
    for ident, statements_ in apply_statements.items():
        if ident == "__data":
            continue
        apply.append(f"-- Squash {ident} statements.")
        apply.extend(statements_)

    data_statements = apply_statements.get("__data", [])
    if data_statements:
        apply.append("-- Squash data statements.")
        apply.extend(data_statements)

    rollback = []
    rollback_data_statements = rollback_statements.get("__data", [])
    if rollback_data_statements:
        rollback.append("-- Squash data statements.")
        for data_statements in reversed(rollback_data_statements):
            rollback.extend(reversed(data_statements))

    for ident, statements_ in reversed(rollback_statements.items()):
        if ident == "__data":
            continue
        rollback.append(f"-- Squash {ident} statements.")
        for migration_statements in reversed(statements_):
            rollback.extend(reversed(migration_statements))

    content = template.format(
        message=message,
        depends=depends,
        apply="\n\n".join(apply),
        rollback="\n\n".join(rollback),
        squashed=squashed_comment,
    )
    path.write_text(content)

    return Migration(latest.id, path, set())


# Object types whose name the sqlparse fallback extracts, the first one found in the statement wins.
OBJECT_KEYWORDS = (
    "TABLE",
    "AGGREGATE",
    "INDEX",
    "SCHEMA",
    "EXTENSION",
    "TRIGGER",
    "TYPE",
    "DOMAIN",
    "SEQUENCE",
    "VIEW",
    "FUNCTION",
)


@dataclass
class ParsedStatement:
    statement: str
    statement_type: str
    identifier: str | None


def _identifier(token: sqlparse.sql.Token | None) -> str | None:
    if isinstance(token, (sqlparse.sql.Identifier, sqlparse.sql.Function)):
        name = token.get_real_name()
        if name is not None:
            return name
        # Grouped around a builtin name (`positive AS int`), which get_real_name skips.
        token = token.token_first(skip_cm=True)
    # sqlparse lexes names that match builtins (such as `positive`) as bare name tokens.
    if token is not None and token.ttype in sqlparse.tokens.Name:
        return token.value
    return None


def parse(statement: str, logger: Logger | None = None) -> ParsedStatement:
    logger = logger or logger_
    parsed = sqlparse.parse(statement)[0]

    type_ = parsed.get_type()

    identifier = None
    if type_ in ("CREATE", "ALTER", "DROP", "CREATE OR REPLACE"):
        idx, action = parsed.token_next_by(
            m=[(sqlparse.tokens.Keyword, keyword) for keyword in OBJECT_KEYWORDS],
        )
        if idx is None:
            # An object type without an identifier to group by, callers report it.
            logger.debug("parsed tokens: %s", parsed.tokens)
            return ParsedStatement(statement, type_, None)

        exists_idx, _token = parsed.token_next_by(
            idx=idx,
            m=[(sqlparse.tokens.Keyword, "IF EXISTS"), (sqlparse.tokens.Keyword, "IF NOT EXISTS")],
        )
        if action.value == "INDEX":
            """
            Fetch tbl_ident from CREATE INDEX statements.
            Fetch ident from DROP INDEX statements.

            CREATE [UNIQUE] INDEX [CONCURRENTLY] [IF NOT EXISTS] ident ON tbl_ident;
            DROP INDEX [CONCURRENTLY] [IF EXISTS] ident;
            """
            c_idx, _c_keyword = parsed.token_next_by(idx=exists_idx or idx, m=(sqlparse.tokens.Keyword, "CONCURRENTLY"))
            on_idx, _on_keyword = parsed.token_next_by(
                idx=c_idx or exists_idx or idx,
                m=(sqlparse.tokens.Keyword, "ON"),
            )
            idx, ident_token = parsed.token_next(on_idx or c_idx or exists_idx or idx, skip_ws=True, skip_cm=True)
            identifier = _identifier(ident_token)
        else:
            # TABLE, AGGREGATE, IF [NOT] EXISTS EXTENSION, TYPE, DOMAIN, ...
            idx, ident_token = parsed.token_next(exists_idx or idx, skip_ws=True, skip_cm=True)
            identifier = _identifier(ident_token)

    logger.debug("parsed tokens: %s", parsed.tokens)

    return ParsedStatement(statement, type_, identifier)


class ParseError(BadMigrationError): ...


# sqlglot describes tokens by their repr, e.g. "Expected table name but got <Token token_type: ..., text: (, ...>".
TOKEN_REPR = re.compile(r"<Token token_type: [^,]+, text: (?P<text>.*?), line: \d+, col: \d+, .*?>")


def parse_error_message(e: sqlglot.errors.ParseError) -> str:
    """Describe a sqlglot parse error as `<description>. Line: <n>, Column: <n>`, with tokens shown by their text."""
    error = e.errors[0] if e.errors else {"description": str(e).splitlines()[0]}
    description = TOKEN_REPR.sub(r"\g<text>", str(error["description"])).rstrip(".")
    location = f" Line: {error['line']}, Column: {error['col']}" if "line" in error else ""
    return f"{description}.{location}"


def parse_sqlglot(statement: str, logger: Logger | None = None) -> ParsedStatement:
    logger = logger or logger_
    try:
        parsed = sqlglot.parse_one(statement, read="postgres", dialect="postgres")
    except sqlglot.errors.ParseError as e:
        raise ParseError(parse_error_message(e)) from e

    identifier = None
    if isinstance(parsed, (exp.Create, exp.Alter, exp.Drop)):
        ident = parsed.find(exp.Table)
        if ident is None:
            identifier = None
        elif ident.this is not None:
            identifier = ident.name
        else:
            identifier = str(ident).replace('"', "")
    elif isinstance(parsed, exp.Command):
        # Unhandled syntax by sqlglot, fallback to sqlparse
        logger.warning("sqlglot failed to parse, falling back to sqlparse.")
        return parse(statement, logger)

    return ParsedStatement(statement, parsed.__class__.__name__.upper(), identifier)
