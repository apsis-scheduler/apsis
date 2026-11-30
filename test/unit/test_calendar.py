import ora
import pytest

from apsis.lib.calendar import get_calendar

# -------------------------------------------------------------------------------


def weekdays(cal):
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
    ],
)
def test_expression(expr, expected):
    assert weekdays(get_calendar(expr)) == expected


def test_expression_name():
    cal = get_calendar(" Mon-Fri&~Wed ")
    assert cal.name == str(cal) == "Mon-Fri&~Wed"


def test_plain_name():
    cal = get_calendar("Mon-Fri")
    assert cal.name == "Mon-Fri"
    assert weekdays(cal) == ["Mon", "Tue", "Wed", "Thu", "Fri"]


@pytest.mark.parametrize("name", ["nope", "Mon-Fri & ~nope"])
def test_unknown_name(name):
    with pytest.raises(LookupError, match="no such calendar: nope$"):
        get_calendar(name)


@pytest.mark.parametrize("expr", ["Mon &", "& Mon", "(Mon | Tue", "(Mon ~Tue)", "Mon )", "()"])
def test_malformed_expression(expr):
    with pytest.raises(ValueError, match="invalid calendar expression"):
        get_calendar(expr)
