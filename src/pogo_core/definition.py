"""Find the current, or last dropped, definition of a view or materialized view in a project's migrations."""

from __future__ import annotations

import dataclasses
import re
import typing as t

from sqlglot.dialects.postgres import Postgres
from sqlglot.tokens import Token, TokenType

from pogo_core.error import BadMigrationError
from pogo_core.migration import read_sql_migration

if t.TYPE_CHECKING:
    from pogo_core.migration import Migration

Kind = t.Literal["view", "materialized view"]

# Tokens that separate names rather than being part of one.
_PUNCTUATION = {TokenType.DOT, TokenType.COMMA, TokenType.L_PAREN, TokenType.R_PAREN, TokenType.SEMICOLON}


class DefinitionNotFoundError(BadMigrationError):
    """No migration defines the object, or it has been dropped since (or, looking for a dropped one, it hasn't)."""


class AmbiguousDefinitionError(BadMigrationError):
    """More than one migration defines the object without depending on the latest one's predecessors."""


@dataclasses.dataclass(frozen=True)
class Index:
    """An index currently on the object: its name (None if Postgres named it) and its `CREATE INDEX` statement."""

    name: str | None
    statement: str


@dataclasses.dataclass(frozen=True)
class Definition:
    """The current definition of a view or materialized view.

    `statement` is the latest `CREATE` statement as written, `migration` the migration it is in, and `indexes` those
    created on the object since and not dropped. `python_mentions` are python migrations after the definition whose
    text mentions the object: they can't be parsed, so check them by hand. For a dropped object, `dropped_in` is the
    migration that last dropped it, and the rest describe it as it was then.
    """

    name: str
    kind: Kind
    statement: str
    migration: Migration
    indexes: list[Index]
    python_mentions: list[Migration]
    dropped_in: Migration | None = None


@dataclasses.dataclass(frozen=True)
class _Statement:
    action: t.Literal["create", "drop", "create index", "drop index"]
    names: list[str]
    kind: Kind | None = None
    index: str | None = None


def _words(tokens: list[Token]) -> list[str]:
    """Upper-cased text of keyword tokens; quoted identifiers keep a marker so they never match a keyword."""
    return ["\0" if token.token_type == TokenType.IDENTIFIER else token.text.upper() for token in tokens]


def _name(tokens: list[Token], i: int) -> tuple[str, int]:
    """Read a (possibly qualified) name starting at token `i`, returning it normalised and the next index.

    Unquoted names are case-folded, as Postgres does; quoted names keep their case.
    """
    parts = []
    while i < len(tokens) and tokens[i].token_type not in _PUNCTUATION:
        token = tokens[i]
        parts.append(token.text if token.token_type == TokenType.IDENTIFIER else token.text.lower())
        if i + 1 >= len(tokens) or tokens[i + 1].token_type != TokenType.DOT:
            return ".".join(parts), i + 1
        i += 2
    return ".".join(parts), i


def _names(tokens: list[Token], i: int) -> list[str]:
    """Read a comma separated list of names starting at token `i`."""
    names = []
    while i < len(tokens):
        name, i = _name(tokens, i)
        if name:
            names.append(name)
        if i < len(tokens) and tokens[i].token_type == TokenType.COMMA:
            i += 1
        else:
            break
    return names


def _skip(words: list[str], i: int, *optional: str) -> int:
    """Skip an optional run of keywords, such as `IF NOT EXISTS`, at word `i`."""
    if words[i : i + len(optional)] == list(optional):
        return i + len(optional)
    return i


def classify(statement: str) -> _Statement | None:
    """Classify a statement that creates or drops a view, materialized view or index, from its head.

    Only the tokens up to the names are read, so the body (however large) is never parsed.
    """
    try:
        tokens = Postgres().tokenizer_class().tokenize(statement)
    except Exception:  # noqa: BLE001 the tokenizer raises bare exceptions; such a statement isn't one we track
        return None
    words = _words(tokens)

    i = 0
    if words[:1] == ["CREATE"]:
        i = _skip(words, _skip(words, 1, "OR", "REPLACE"), "UNIQUE")
        if words[i : i + 2] == ["MATERIALIZED", "VIEW"] or words[i : i + 1] == ["VIEW"]:
            kind: Kind = "materialized view" if words[i] == "MATERIALIZED" else "view"
            i = _skip(words, i + (2 if kind == "materialized view" else 1), "IF", "NOT", "EXISTS")
            name, _ = _name(tokens, i)
            return _Statement("create", [name], kind=kind)
        if words[i : i + 1] == ["INDEX"]:
            i = _skip(words, _skip(words, i + 1, "CONCURRENTLY"), "IF", "NOT", "EXISTS")
            index = None
            if words[i : i + 1] != ["ON"]:
                index, i = _name(tokens, i)
            i = _skip(words, _skip(words, i, "ON"), "ONLY")
            table, _ = _name(tokens, i)
            return _Statement("create index", [table], index=index)
    elif words[:1] == ["DROP"]:
        if words[1:3] == ["MATERIALIZED", "VIEW"] or words[1:2] == ["VIEW"]:
            i = _skip(words, 3 if words[1] == "MATERIALIZED" else 2, "IF", "EXISTS")
            return _Statement("drop", _names(tokens, i))
        if words[1:2] == ["INDEX"]:
            i = _skip(words, _skip(words, 2, "CONCURRENTLY"), "IF", "EXISTS")
            return _Statement("drop index", _names(tokens, i))
    return None


def _qualified(name: str, schema_name: str) -> str:
    return name if "." in name else f"{schema_name}.{name}"


def _bare(name: str) -> str:
    return name.rsplit(".", 1)[-1]


def _strip_leading_comments(statement: str) -> str:
    """Drop the comment lines before a statement (they describe its migration), keeping the statement as written."""
    lines = statement.splitlines()
    while lines and (not lines[0].strip() or lines[0].lstrip().startswith("--")):
        lines.pop(0)
    return "\n".join(lines)


def _ancestors(migration: Migration, by_id: dict[str, Migration]) -> set[str]:
    seen: set[str] = set()
    stack = list(migration.depends_ids)
    while stack:
        migration_id = stack.pop()
        if migration_id not in seen and migration_id in by_id:
            seen.add(migration_id)
            stack.extend(by_id[migration_id].depends_ids)
    return seen


@dataclasses.dataclass
class _IndexState:
    index: Index
    dropped_in: Migration | None = None


@dataclasses.dataclass
class _Replay:
    """The state of one object while replaying migrations in the order they ran."""

    target: str
    schema_name: str
    definition: tuple[str, Kind, Migration] | None = None
    dropped: tuple[tuple[str, Kind, Migration], list[Index]] | None = None
    dropped_in: Migration | None = None
    definers: list[Migration] = dataclasses.field(default_factory=list)
    index_states: list[_IndexState] = dataclasses.field(default_factory=list)
    python_mentions: list[Migration] = dataclasses.field(default_factory=list)

    def indexes(self, dropping_in: Migration | None = None) -> list[Index]:
        """The indexes on the object, in the order they were created; dropping it in `dropping_in`, also those dropped
        earlier in that migration, which was clearing them out of the way.
        """
        return [
            state.index
            for state in self.index_states
            if state.dropped_in is None or (dropping_in is not None and state.dropped_in.id == dropping_in.id)
        ]

    def python(self, migration: Migration) -> None:
        mention = re.compile(rf"\b{re.escape(_bare(self.target))}\b", re.IGNORECASE)
        if (self.definition or self.dropped) is not None and mention.search(migration.path.read_text()):
            self.python_mentions.append(migration)

    def statement(self, migration: Migration, statement: str, classified: _Statement) -> None:
        targeted = self.target in [_qualified(n, self.schema_name) for n in classified.names]
        if classified.action == "create" and targeted:
            self.definition = (_strip_leading_comments(statement), t.cast("Kind", classified.kind), migration)
            self.definers.append(migration)
            self.index_states, self.python_mentions = [], []
        elif classified.action == "drop" and targeted:
            if self.definition is not None:
                self.dropped = (self.definition, self.indexes(dropping_in=migration))
            self.definition, self.dropped_in, self.index_states = None, migration, []
        elif classified.action == "create index" and targeted and self.definition is not None:
            name = classified.index and _bare(classified.index)
            self.index_states = [state for state in self.index_states if name is None or state.index.name != name]
            self.index_states.append(_IndexState(Index(name, _strip_leading_comments(statement))))
        elif classified.action == "drop index":
            names = {_bare(index) for index in classified.names}
            for state in self.index_states:
                if state.dropped_in is None and state.index.name in names:
                    state.dropped_in = migration


def _replay(migrations: list[Migration], name: str, schema_name: str) -> _Replay:
    target = _qualified(_name(Postgres().tokenizer_class().tokenize(name), 0)[0], schema_name)
    replay = _Replay(target, schema_name)

    for migration in migrations:
        if not migration.is_sql:
            replay.python(migration)
            continue
        for statement in read_sql_migration(migration.path).apply_statements:
            if classified := classify(statement):
                replay.statement(migration, statement, classified)
    return replay


def _check_ordered(replay: _Replay, latest: Migration, migrations: list[Migration]) -> None:
    ancestors = _ancestors(latest, {m.id: m for m in migrations})
    unordered = sorted({m.id for m in replay.definers if m.id != latest.id and m.id not in ancestors})
    if unordered:
        msg = (
            f"{replay.target} is defined in {latest.id} and in {', '.join(unordered)}, which {latest.id} doesn't "
            "depend on. Migrations that redefine the same object must depend on each other: fix their dependencies "
            "first."
        )
        raise AmbiguousDefinitionError(msg)


def find_definition(migrations: t.Iterable[Migration], name: str, *, schema_name: str = "public") -> Definition:
    """Find the current definition of a view or materialized view, and the indexes on it.

    `migrations` are loaded and in the order they ran (see `migration.applied_order`); only their apply sections are
    read. `name` may be schema qualified; unqualified names, here and in the migrations, resolve to `schema_name`.

    Raises `DefinitionNotFoundError` when no migration creates the object or it has been dropped since, and
    `AmbiguousDefinitionError` when the latest definition's migration doesn't depend on an earlier one that also
    defines it: migrations that redefine the same object must depend on each other.
    """
    migration_list = list(migrations)
    replay = _replay(migration_list, name, schema_name)

    if replay.definition is None:
        dropped_in = replay.dropped_in
        msg = (
            f"{replay.target} was dropped in {dropped_in.id}."
            if dropped_in
            else f"No migration creates {replay.target}."
        )
        raise DefinitionNotFoundError(msg)

    statement, kind, latest = replay.definition
    _check_ordered(replay, latest, migration_list)

    return Definition(
        name=replay.target,
        kind=kind,
        statement=statement,
        migration=latest,
        indexes=replay.indexes(),
        python_mentions=replay.python_mentions,
    )


def find_dropped_definition(
    migrations: t.Iterable[Migration],
    name: str,
    *,
    schema_name: str = "public",
) -> Definition:
    """Find the definition of a dropped view or materialized view, and the indexes on it, as they were when dropped.

    The counterpart of `find_definition`, to restore an object: the same arguments, migrations and rules apply.
    `dropped_in` is the migration that last dropped it.

    Raises `DefinitionNotFoundError` when no migration creates the object or it is still defined, and
    `AmbiguousDefinitionError` as `find_definition` does for the dropped definition.
    """
    migration_list = list(migrations)
    replay = _replay(migration_list, name, schema_name)

    if replay.definition is not None:
        msg = f"{replay.target} was not dropped: it is defined in {replay.definition[2].id}."
        raise DefinitionNotFoundError(msg)
    if replay.dropped is None:
        msg = f"No migration creates {replay.target}."
        raise DefinitionNotFoundError(msg)

    (statement, kind, latest), indexes = replay.dropped
    _check_ordered(replay, latest, migration_list)

    return Definition(
        name=replay.target,
        kind=kind,
        statement=statement,
        migration=latest,
        indexes=indexes,
        python_mentions=replay.python_mentions,
        dropped_in=replay.dropped_in,
    )
