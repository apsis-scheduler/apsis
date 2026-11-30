import functools
import ora.calendar
import re

# -------------------------------------------------------------------------------

_OPERATORS = re.compile(r"([&|~()])")


def _get_named(name: str) -> ora.Calendar:
    """Gets a calendar by name."""
    try:
        return ora.calendar.get_calendar(name)
    except LookupError:
        raise LookupError(f"no such calendar: {name}") from None


def _parse_or(tokens: list[str]) -> ora.Calendar:
    """Parses calendars joined with `|` off the front of `tokens`."""
    cal = _parse_and(tokens)
    while tokens[:1] == ["|"]:
        del tokens[0]
        cal = cal | _parse_and(tokens)
    return cal


def _parse_and(tokens: list[str]) -> ora.Calendar:
    """Parses calendars joined with `&` off the front of `tokens`."""
    cal = _parse_not(tokens)
    while tokens[:1] == ["&"]:
        del tokens[0]
        cal = cal & _parse_not(tokens)
    return cal


def _parse_not(tokens: list[str]) -> ora.Calendar:
    """Parses a name, a `~` negation or a parenthesized expression off the front of `tokens`."""
    token = tokens.pop(0)
    if token == "~":
        return ~_parse_not(tokens)
    if token == "(":
        cal = _parse_or(tokens)
        if tokens.pop(0) != ")":
            raise ValueError("expected )")
        return cal
    if token in ("&", "|", ")"):
        raise ValueError(f"unexpected {token}")
    return _get_named(token)


def _parse_calendar(expr: str) -> ora.Calendar:
    """Builds the calendar for an expression of names, `&`, `|`, `~` and parentheses."""
    tokens = [t for t in map(str.strip, _OPERATORS.split(expr)) if t]
    try:
        cal = _parse_or(tokens)
        if tokens:
            raise ValueError(f"unexpected {tokens[0]}")
    except (IndexError, ValueError):
        raise ValueError(f"invalid calendar expression: {expr}") from None
    cal.name = expr.strip()
    return cal


# Cache calendars.  We assume on-disk calendars don't change during the
# scheduler's lifetime.
@functools.cache
def get_calendar(name):
    name = str(name)
    if _OPERATORS.search(name):
        return _parse_calendar(name)
    return _get_named(name)
