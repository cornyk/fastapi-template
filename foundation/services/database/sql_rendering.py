"""Render SQL for diagnostics without changing query execution.

Rendered strings retain actual values and
must never become executable queries. SQLAlchemy and its driver still own real
parameter binding; this tokenizer only recognizes enough syntax to keep quoted
text and comments from being mistaken for placeholders.
"""

import re
from collections.abc import Mapping, Sequence
from functools import lru_cache

from psycopg.sql import Literal
from sqlalchemy import literal
from sqlalchemy.engine import Dialect

from foundation.core.logging.safety import single_line

# Skip literals, identifiers and comments before considering driver placeholders.
_TOKENS = re.compile(
    r"(?P<string>\b[Ee]'(?:''|\\.|[^'])*'|'(?:''|[^'])*')|(?P<quoted>\"(?:\"\"|[^\"])*\")|"
    r"(?P<dollar>\$\$.*?\$\$|\$(?P<tag>[A-Za-z_][A-Za-z_0-9]*)\$.*?\$(?P=tag)\$)|"
    r"(?P<comment>--[^\n]*(?:\n|$)|/\*.*?\*/)|"
    r"(?P<percent>%%)|(?P<pyformat>%\((?P<key>[^)]+)\)[sbt])|"
    r"(?P<format>%[sbt])|(?P<qmark>\?)|"
    r"(?P<numeric>\$[0-9]+|(?<!:):[0-9]+)|"
    r"(?P<named>(?<!:):[A-Za-z_][A-Za-z_0-9]*)",
    re.DOTALL,
)
# Strings the driver does not simply wrap in quotes: escapes, NUL, surrogates.
_SPECIAL_TEXT = re.compile("[\\\\\x00\ud800-\udfff]")
# Longest statement whose parsed form is kept; longer ones are parsed each time.
_CACHED_STATEMENT_CHARS = 8192

# Static text before each placeholder with the placeholder's key, then the rest.
_Template = tuple[tuple[tuple[str, str | int], ...], str]


def _literal(value, dialect) -> str:
    """Adapt the actual bound value using the driver's literal representation.

    Adaptation failures yield a marker so logging cannot reject an otherwise
    valid query. Rendered values must never be passed back to database execution.
    """
    if value is None:
        return "NULL"
    try:
        if dialect.name == "postgresql":
            # What psycopg renders for the usual types, without building an adapter.
            kind = type(value)
            if kind is int and value >= 0:
                return str(value)
            if kind is str and _SPECIAL_TEXT.search(value) is None:
                return "'" + value.replace("'", "''") + "'"
            return Literal(value).as_string()
        return str(
            literal(value).compile(
                dialect=dialect, compile_kwargs={"literal_binds": True}
            )
        )
    except Exception:  # noqa: BLE001 - diagnostic adapters must not fail business SQL.
        # Do not call arbitrary repr() or let a diagnostic adaptation fail a valid query.
        return "'[UNSUPPORTED_VALUE]'"


def _parse(statement: str, style: str) -> _Template:
    """Split a statement at the placeholders of one parameter style.

    Quoted text and comments are skipped. Layout newlines become spaces and
    other control characters are escaped here, once per statement.
    """
    slots: list[tuple[str, str | int]] = []
    text: list[str] = []
    end = position = 0

    def static(part: str) -> str:
        """Keep the statement on one line; newlines inside literals were escaped."""
        return single_line(part.replace("\r", " ").replace("\n", " "))

    for match in _TOKENS.finditer(statement):
        text.append(static(statement[end : match.start()]))
        end = match.end()
        token = match.group()
        kind = match.lastgroup
        key: str | int
        if kind in {"string", "quoted", "dollar", "comment", "percent"}:
            if style in {"pyformat", "format"}:
                token = token.replace("%%", "%")
            text.append(single_line(token))
            continue
        if kind == "pyformat" and style == "pyformat":
            key = match["key"]
        elif kind == "named" and style == "named":
            key = token[1:]
        elif kind in {"qmark", "format"} and style == kind:
            key = position
            position += 1
        elif kind == "numeric" and style in {"numeric", "numeric_dollar"}:
            key = int(token[1:]) - 1
        else:
            text.append(static(token))
            continue
        slots.append(("".join(text), key))
        text = []
    text.append(static(statement[end:]))
    return tuple(slots), "".join(text)


# Applications execute the same statements over and over; only values change.
_parse_cached = lru_cache(maxsize=256)(_parse)


def render_sql(
    statement: str,
    parameters: Mapping[str | int, object] | Sequence[object] | None,
    dialect: Dialect,
) -> str:
    """Render bound parameters into one diagnostic SQL line without changing execution.

    Match only placeholders for the dialect's parameter style; quoted text and
    comments are skipped. SQL bodies display actual values without redaction.
    This tokenizer supports log rendering, not SQL validation or authorization.
    """
    parse = _parse_cached if len(statement) <= _CACHED_STATEMENT_CHARS else _parse
    slots, tail = parse(statement, dialect.paramstyle)
    parts: list[str] = []
    for text, key in slots:
        parts.append(text)
        parts.append(_bound_value(parameters, key, dialect))
    parts.append(tail)
    return "".join(parts)


def _bound_value(
    parameters: Mapping[str | int, object] | Sequence[object] | None,
    key: str | int,
    dialect: Dialect,
) -> str:
    """Render one parameter on one line, or a marker when the driver got none."""
    try:
        if isinstance(parameters, (dict, Mapping)):
            value = parameters[key]
        elif parameters is None or not isinstance(key, int):
            return "'[UNAVAILABLE_PARAMETER]'"
        else:
            value = parameters[key]
    except (KeyError, IndexError, TypeError):
        return "'[UNAVAILABLE_PARAMETER]'"
    return single_line(_literal(value, dialect))
