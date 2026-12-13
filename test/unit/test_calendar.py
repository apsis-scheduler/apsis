from collections.abc import Iterator
from pathlib import Path

import ora
import ora.calendar
import pytest

from apsis.lib.calendar import get_calendar

# -------------------------------------------------------------------------------


def weekdays(cal: ora.Calendar) -> list[str]:
    """Returns the weekdays of the week of 2024-01-01 that are in `cal`."""
    monday = ora.Date(2024, 1, 1)
    return [format(d, "%a") for d in (monday + i for i in range(7)) if d in cal]


@pytest.mark.parametrize(
    "expr, expected",
    [
        ("Mon-Thu & Wed-Sun", ["Wed", "Thu"]),
        ("Mon | Wed", ["Mon", "Wed"]),
        ("~Mon-Fri", ["Sat", "Sun"]),
        ("~~Mon", ["Mon"]),
        # ~ binds tighter than & which binds tighter than |
        ("~Mon-Fri | Mon & Mon-Tue", ["Mon", "Sat", "Sun"]),
        ("~(Mon-Fri | Sat) & Sat-Sun", ["Sun"]),
        ("(Mon | Tue-Wed) & Wed-Thu", ["Wed"]),
        ("Mon-Wed & Tue-Thu & Wed-Fri | Sat | Sun", ["Wed", "Sat", "Sun"]),
    ],
)
def test_expression(expr, expected):
    assert weekdays(get_calendar(expr)) == expected


def test_expression_name():
    cal = get_calendar(" Mon-Fri&~Wed ")
    assert cal.name == str(cal) == "Mon-Fri&~Wed"


@pytest.fixture
def file_calendars(tmp_path: Path) -> Iterator[None]:
    """Points ora at a calendar dir with `hols` over 2024-01 and `later` over 2024-02."""
    (tmp_path / "hols.cal").write_text(
        "START 2024-01-01\nSTOP 2024-02-01\n2024-01-01\n2024-01-15\n"
    )
    (tmp_path / "later.cal").write_text("START 2024-02-01\nSTOP 2024-03-01\n2024-02-01\n")
    old_dir = ora.calendar.get_calendar_dir()
    ora.calendar.set_calendar_dir(tmp_path)
    get_calendar.cache_clear()
    yield
    ora.calendar.set_calendar_dir(old_dir)
    get_calendar.cache_clear()


@pytest.mark.parametrize(
    "expr, in_cal",
    [
        ("Mon-Fri & ~hols", lambda d, weekday, hols: d in weekday and d not in hols),
        ("hols | Sat", lambda d, weekday, hols: d in hols or d.weekday == ora.Sat),
    ],
)
def test_different_ranges(file_calendars, expr, in_cal):
    weekday = get_calendar("Mon-Fri")
    hols = get_calendar("hols")
    cal = get_calendar(expr)
    assert cal.range == hols.range
    start, stop = hols.range
    expected = [d for d in (start + i for i in range(stop - start)) if in_cal(d, weekday, hols)]
    assert list(cal.dates_array) == expected


def test_ranges_do_not_overlap(file_calendars):
    with pytest.raises(ValueError, match="hols & later: calendar ranges do not overlap"):
        get_calendar("hols & later")


def test_plain_name():
    cal = get_calendar("Mon-Fri")
    assert cal.name == "Mon-Fri"
    assert weekdays(cal) == ["Mon", "Tue", "Wed", "Thu", "Fri"]


def test_weekday_name():
    assert weekdays(get_calendar(ora.Mon)) == ["Mon"]


@pytest.mark.parametrize("name", ["nope", "Mon-Fri & ~nope"])
def test_unknown_name(name):
    with pytest.raises(LookupError, match="no such calendar: nope$"):
        get_calendar(name)


@pytest.mark.parametrize(
    "expr, detail",
    [
        ("Mon &", "unexpected end"),
        ("& Mon", "unexpected &"),
        ("(Mon | Tue", "expected )"),
        ("(Mon ~", "expected )"),
        ("Mon )", "unexpected )"),
        ("()", "unexpected )"),
    ],
)
def test_malformed_expression(expr, detail):
    with pytest.raises(ValueError) as exc_info:
        get_calendar(expr)
    assert str(exc_info.value) == f"invalid calendar expression: {expr}: {detail}"
