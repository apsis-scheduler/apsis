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


def _clip(cal0: ora.Calendar, cal1: ora.Calendar) -> tuple[ora.Calendar, ora.Calendar]:
    """Rebuilds calendars with different ranges over the range they share."""
    if cal0.range == cal1.range:
        return cal0, cal1
    start = max(cal0.range[0], cal1.range[0])
    stop = min(cal0.range[1], cal1.range[1])
    if start >= stop:
        raise ValueError("calendar ranges do not overlap")
    return tuple(
        ora.Calendar((start, stop), dates[(start <= dates) & (dates < stop)])
        for dates in (cal0.dates_array, cal1.dates_array)
    )


def _parse_or(tokens: list[str]) -> ora.Calendar:
    """Parses calendars joined with `|` off the front of `tokens`."""
    cal = _parse_and(tokens)
    while tokens[:1] == ["|"]:
        del tokens[0]
        cal, other = _clip(cal, _parse_and(tokens))
        cal = cal | other
    return cal


def _parse_and(tokens: list[str]) -> ora.Calendar:
    """Parses calendars joined with `&` off the front of `tokens`."""
    cal = _parse_not(tokens)
    while tokens[:1] == ["&"]:
        del tokens[0]
        cal, other = _clip(cal, _parse_not(tokens))
        cal = cal & other
    return cal


def _parse_not(tokens: list[str]) -> ora.Calendar:
    """Parses a name, a `~` negation or a parenthesized expression off the front of `tokens`."""
    if not tokens:
        raise ValueError("unexpected end")
    token = tokens.pop(0)
    if token == "~":
        return ~_parse_not(tokens)
    if token == "(":
        cal = _parse_or(tokens)
        if tokens[:1] != [")"]:
            raise ValueError("expected )")
        del tokens[0]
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
    except ValueError as exc:
        raise ValueError(f"invalid calendar expression: {expr}: {exc}") from None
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
