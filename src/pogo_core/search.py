"""Search migration files for text."""

from __future__ import annotations

import dataclasses
import re
import typing as t

if t.TYPE_CHECKING:
    from pogo_core.migration import Migration

Section = t.Literal["apply", "rollback"]

APPLY_MARKER = "-- migrate: apply"
ROLLBACK_MARKER = "-- migrate: rollback"


@dataclasses.dataclass(frozen=True)
class Match:
    """A matching line: its number in the file, its text, and its section (None in python migrations)."""

    line_number: int
    line: str
    section: Section | None


@dataclasses.dataclass(frozen=True)
class Result:
    """A migration with at least one matching line."""

    migration: Migration
    matches: list[Match]


def compile_pattern(pattern: str, *, regex: bool = False, ignore_case: bool = False) -> re.Pattern[str]:
    """Compile a search pattern: plain text unless `regex`. Raises `re.error` for an invalid regex."""
    return re.compile(pattern if regex else re.escape(pattern), re.IGNORECASE if ignore_case else 0)


def lines(migration: Migration) -> t.Iterator[tuple[int, str, Section | None]]:
    """Yield the searchable lines of a migration with their numbers and sections.

    In a sql migration, the apply and rollback sections (not the header or the section markers); in a python
    migration, every line, with no section. Useful for showing context around matches.
    """
    file_lines = migration.path.read_text().splitlines()
    if not migration.is_sql:
        for line_number, line in enumerate(file_lines, start=1):
            yield line_number, line, None
        return

    section: Section | None = None
    for line_number, line in enumerate(file_lines, start=1):
        if APPLY_MARKER in line:
            section = "apply"
        elif ROLLBACK_MARKER in line:
            section = "rollback"
        elif section is not None:
            yield line_number, line, section


def search(
    migrations: t.Iterable[Migration],
    pattern: str,
    *,
    regex: bool = False,
    ignore_case: bool = False,
) -> list[Result]:
    """Search migrations for `pattern`, keeping their order and leaving out those without a match.

    `pattern` is plain text unless `regex`, and is matched against each line of the apply and rollback sections (every
    line of python migrations). Raises `re.error` for an invalid regex.
    """
    compiled = compile_pattern(pattern, regex=regex, ignore_case=ignore_case)
    results = []
    for migration in migrations:
        matches = [Match(n, line, section) for n, line, section in lines(migration) if compiled.search(line)]
        if matches:
            results.append(Result(migration, matches))
    return results
