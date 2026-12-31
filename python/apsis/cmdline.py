from collections import defaultdict
from collections.abc import Callable, Iterator, Sequence
from ora import Time, Daytime, NonexistentDateDaytime, now, get_display_time_zone
import rich.box
import rich.console
from rich.markup import escape
from rich.style import Style
from rich.table import Table
from rich.text import Text
import rich.theme
import shlex
import yaml

import apsis.lib.itr
import apsis.lib.memo
import apsis.lib.parse
import apsis.lib.py
import apsis.lib.string
from apsis.runs import Instance

# -------------------------------------------------------------------------------

THEME = rich.theme.Theme(
    {
        "arg": "#5f5f87",
        "error": "red1",
        "job": "#008787",
        "key": "color(244)",
        "param": "#5f5f87",
        "run": "#00af87",
        "time": "#505050",
        "warning": "orange3",
    }
)


@apsis.lib.memo.memoize
def get_console(*, stderr: bool = False) -> rich.console.Console:
    return rich.console.Console(theme=THEME, stderr=stderr)


# -------------------------------------------------------------------------------

TABLE_KWARGS = {
    "box": rich.box.SIMPLE_HEAVY,
    "padding": (0, 0),
    "show_edge": False,
}

STATE_STYLE = {
    "new": Style(color="#00005f"),
    "scheduled": Style(color="#767676"),
    "starting": Style(color="#767676"),
    "waiting": Style(color="#626262"),
    "running": Style(color="#af8700"),
    "stopping": Style(color="#767676"),
    "success": Style(color="#00875f"),
    "failure": Style(color="#af0000"),
    "error": Style(color="#af00af"),
    "skipped": Style(color="#888888"),
}

_STATE_SYM = {
    "new": ".",
    "scheduled": "O",
    "starting": "›",
    "waiting": "|",
    "running": "»",
    "stopping": "≯",
    "success": "+",
    "failure": "X",
    "error": "!",
    "skipped": "-",
}

STATE_SYM = {
    s: Text("[") + Text(c, style=STATE_STYLE[s]) + Text("]") for s, c in _STATE_SYM.items()
}

# -------------------------------------------------------------------------------


def indent(string, indent):
    ind = " " * indent
    return "\n".join(ind + l for l in string.splitlines())


def format_duration(sec):
    m, s = divmod(int(round(sec)), 60)
    h, m = divmod(m, 60)
    d, h = divmod(h, 24)
    return (
        f"{d}:{h:02}:{m:02}:{s:02}" if d > 0 else f"{h}:{m:02}:{s:02}" if h > 0 else f"{m}:{s:02}"
    )


def format_time(time):
    return "" if time == "" else format(Time(time), "%D %C@")


def match_state(state):
    return apsis.lib.string.prefix_match(STATE_STYLE.keys(), state.lower())


def get_run_start(run):
    return run["times"].get("running", run["times"].get("schedule", ""))


def get_run_elapsed(cur, run):
    try:
        start = Time(run["times"]["running"])
    except KeyError:
        return None
    else:
        return Time(cur if run["state"] == "running" else run["times"][run["state"]]) - start


def format_jso(jso, indent=0):
    ind = " " * indent
    wid = 12 - indent
    keys = (k for k in jso if k not in {"str"})
    keys = apsis.lib.py.to_front(keys, ("type",))
    return "\n".join(f"{ind}[key]{k:{wid}s}:[/] {escape(str(jso[k]))}" for k in keys)


def print_cond(cond, con, *, verbosity=0):
    if verbosity < 1:
        con.print(f"- {cond['str']}")
    else:
        con.print("•" + format_jso(cond, indent=2)[1:])


def format_program(program, *, verbosity=0, indent=0):
    return (
        f"{program['type']}: [bold]{escape(program['str'])}[/]"
        if verbosity < 1
        else format_jso(program, indent=indent)
    )


def format_schedule(schedule, indent=0):
    yield from format_jso(schedule, indent=indent)


def format_params(params):
    return ", ".join(f"[param]{p}[/]" for p in params)


def format_instance(run):
    return (
        f"[job]{escape(run['job_id'])}[/]("
        + ", ".join(f"{k}=[arg]{escape(str(v))}[/]" for k, v in run["args"].items())
        + ")"
    )


def print_job(job, con):
    # FIXME: Do better.
    con.print(yaml.dump(job))


def print_jobs(jobs, con):
    table = Table(**TABLE_KWARGS)
    table.add_column("job_id", style="job")
    table.add_column("params")
    table.add_column("labels")
    for job in sorted(jobs, key=lambda j: j["job_id"]):
        table.add_row(
            job["job_id"],
            "(" + format_params(job["params"]) + ")",
            " ".join(job.get("metadata", {}).get("labels", [])),
        )
    con.print(table)


def print_run(run, con, *, verbosity=0, run_log=None, similar_runs=None):
    # Run ID.
    run_id = run["run_id"]
    job = format_instance(run)
    con.print(f"[bold]run [run]{run_id}[/] {job}")

    def header(title):
        if verbosity >= 1:
            con.print()
            con.print(f"[u]{title}[/]")

    elapsed = get_run_elapsed(now(), run)
    elapsed = "" if elapsed is None else format_duration(elapsed)

    program = run.get("program", None)
    if program:
        header("Program")
        con.print(format_program(program, verbosity=verbosity))

    # Format conds.
    header("Conditions")
    if len(run["conds"]) > 0:
        for cond in run["conds"]:
            print_cond(cond, con, verbosity=verbosity)
    else:
        print("none")

    if verbosity < 1:
        state = run["state"]
        fmt_time = lambda n: format_time(run["times"][n])
        if state == "scheduled":
            time = "for " + fmt_time("schedule")
        elif state == "running":
            time = "since " + fmt_time("running")
        else:
            time = "at " + fmt_time(state)
        if elapsed:
            time += f" elapsed {elapsed}"
        con.print(STATE_SYM[state] + " " + time)

    if run_log is not None:
        header("Log")
        print_run_log(run_log, con)

    if verbosity > 0 and len(similar_runs) > 0:
        header("Run History")
        print_runs(similar_runs, con, arg_style=None)

    con.print()


def print_run_log(run_log, con):
    table = Table(show_header=False, **TABLE_KWARGS)
    table.add_column("time", style="time")
    table.add_column("message")
    for h in run_log:
        table.add_row(format_time(Time(h["timestamp"])), escape(h["message"]))
    con.print(table)


def print_runs(runs, con, *, arg_style="separate"):
    if len(runs) == 0:
        con.print("[red]No runs.[/]")
        return

    # FIXME: Support other sorts.
    runs = sorted(runs.values(), key=get_run_start)

    cur = now()

    table = Table(**TABLE_KWARGS)
    table.add_column("run_id")
    table.add_column("ste")
    table.add_column("start", style="time")
    table.add_column("elapsed", justify="right")
    table.add_column("job_id")
    if arg_style == "combined":
        for arg in runs[0]["args"]:
            table.add_column(arg)
    elif arg_style == "combined":
        table.add_column("args")

    for run in runs:
        elapsed = get_run_elapsed(cur, run)
        row = [
            f"[run]{run['run_id']}[/]",
            STATE_SYM[run["state"]],
            format_time(get_run_start(run)),
            "" if elapsed is None else format_duration(elapsed),
            f"[job]{run['job_id']}[/]",
        ]
        if arg_style == "combined":
            row.extend(run["args"].values())
        elif arg_style == "separate":
            row.append(" ".join(f"{k}={v}" for k, v in run["args"].items()))
        table.add_row(*row)

    con.print(table)
    con.print()


# shown for why a downstream instance is left out, other reasons show in its state
LEFT_OUT_TEXT = {
    "never": "never rerun in bulk",
    "cycle": "in a dependency cycle",
    "excluded": "excluded",
}


def _walk_tree(
    roots: list[dict], get_children: Callable[[dict], list[dict]]
) -> Iterator[tuple[dict, int]]:
    """Yields each node under `roots` with its depth, depth first."""
    stack = [(n, 0) for n in reversed(roots)]
    while stack:
        node, depth = stack.pop()
        yield node, depth
        stack.extend((c, depth + 1) for c in reversed(get_children(node)))


def _print_tree_line(state: str, depth: int, line: str, con: rich.console.Console) -> None:
    """Prints `line` of markup after the symbol of `state`, indented to `depth`."""
    indent = Text("  " * depth)
    con.print(indent + STATE_SYM[state] + " " + Text.from_markup(line), soft_wrap=True)


def print_downstream(tree: dict, choice: str, con: rich.console.Console) -> None:
    """
    Prints a downstream tree from the API as rerun with `choice`.
    """
    children = defaultdict(list)
    for node in tree["instances"]:
        parent = node["parents"][0]
        children[Instance(parent["job_id"], parent["args"])].append(node)

    # depth first so each instance prints under its tree parent
    for node, depth in _walk_tree(
        [tree["root"]], lambda n: children[Instance(n["job_id"], n["args"])]
    ):
        line = f"[run]{node['run_id']}[/] {format_instance(node)} {node['state']}"
        if node["state_reason"] is not None:
            line += f": {escape(node['state_reason'])}"
        left_out = node.get("choices", {}).get(choice)
        if left_out is not None and not left_out["included"]:
            if left_out["parent"] is None:
                why = LEFT_OUT_TEXT.get(left_out["reason"])
            else:
                why = f"needs {escape(left_out['parent']['job_id'])}"
            if why is not None:
                line += f"  [warning]{why}[/]"
        # an older server sends no waits_on
        jobs = {i["job_id"] for i in node.get("waits_on", [])}
        if jobs:
            on = escape(jobs.pop()) if len(jobs) == 1 else f"{len(jobs)} jobs"
            line += f"  waits on {on} outside this rerun"
        _print_tree_line(node["state"], depth, line, con)

    total = len(tree["instances"])
    counts = tree["counts"]
    others = "".join(f", {n} with {c}" for c, n in counts.items() if c != choice)
    con.print(
        f"{counts[choice]} of {total} dependents would be rerun with {choice}{others}",
        soft_wrap=True,
    )


def print_rerun_batch(batch: dict, con: rich.console.Console) -> None:
    """
    Prints a rerun batch from the API.
    """
    runs = batch["planned"]
    noun = "run" if runs == 1 else "runs"
    con.print(f"started rerun batch {batch['id']} with {runs} {noun}", soft_wrap=True)
    con.print(f"run apsis batch {batch['id']} to view", soft_wrap=True)


# the order the website lists states in
_STATE_ORDER = (
    "new",
    "scheduled",
    "waiting",
    "starting",
    "running",
    "stopping",
    "success",
    "failure",
    "skipped",
    "error",
)


def _format_counts(counts: dict[str, int]) -> str:
    """Formats the run counts by state of a rerun batch."""
    return ", ".join(f"{counts[s]} {s}" for s in sorted(counts, key=_STATE_ORDER.index))


def print_rerun_batches(
    reply: dict,
    con: rich.console.Console,
    *,
    options: Sequence[tuple[str, str | int | None]] = (),
) -> None:
    """
    Prints a page of rerun batches from the API, read with command line `options`.
    """
    batches = reply["batches"]
    if len(batches) == 0:
        con.print("[red]No rerun batches.[/]")
        return

    table = Table(**TABLE_KWARGS)
    table.add_column("batch_id")
    # a narrow terminal wraps a long job instead of cutting it off
    table.add_column("job_id", overflow="fold")
    table.add_column("time", style="time")
    table.add_column("user")
    table.add_column("counts")
    for batch in batches:
        table.add_row(
            batch["id"],
            format_instance(batch),
            format_time(batch["time"]),
            escape(batch["user"] or ""),
            _format_counts(batch["counts"]),
        )
    con.print(table)

    if reply["more"]:
        given = [str(w) for flag, value in options if value is not None for w in (flag, value)]
        command = shlex.join(["apsis", "batches", "--before", batches[-1]["id"], *given])
        con.print(f"run {escape(command)} to view older batches", soft_wrap=True)


# what a batch of each choice reran, in the website's words
CHOICE_DEPENDENTS = {"not-succeeded": "failed dependents", "everything": "all dependents"}


def print_batch_tree(batch: dict, con: rich.console.Console) -> None:
    """
    Prints a rerun batch read from the API, with each run under one it's pinned to.
    """
    # an older batch may have a choice that's since been removed
    dependents = CHOICE_DEPENDENTS.get(batch["choice"], "dependents")
    by = "" if batch["user"] is None else f", by {escape(batch['user'])}"
    con.print(
        f"rerun batch {batch['id']}: {dependents} of [run]{batch['run_id']}[/]{by}"
        f" at {format_time(batch['time'])}",
        soft_wrap=True,
    )
    con.print(_format_counts(batch["counts"]), soft_wrap=True)
    # one per instance, since retries join the batch
    exist = len({Instance(r["job_id"], r["args"]) for r in batch["runs"]})
    if batch.get("creating"):
        so_far = f"{exist} of {batch['planned']}"
        con.print(f"creating, {so_far} runs so far", soft_wrap=True)
    if batch.get("interrupted"):
        made = f"{exist} of {batch['planned']}"
        con.print(f"cut off while being created, {made} runs exist", soft_wrap=True)
    if left := batch.get("changed"):
        # each job once, in the order they were left alone
        jobs = ", ".join(escape(j) for j in dict.fromkeys(i["job_id"] for i in left))
        one = len(left) == 1
        were, they = ("dependent was", "it") if one else ("dependents were", "they")
        con.print(f"{len(left)} {were} left alone since {they} changed, {jobs}", soft_wrap=True)

    listed = {r["run_id"] for r in batch["runs"]}
    roots = []
    children = defaultdict(list)
    for run in batch["runs"]:
        if run["pinned"] and run["pinned"][0] in listed:
            children[run["pinned"][0]].append(run)
        else:
            roots.append(run)

    for run, depth in _walk_tree(roots, lambda r: children[r["run_id"]]):
        line = f"[run]{run['run_id']}[/] {format_instance(run)} {run['state']}"
        # a run printed under another goes without saying what it waits on
        if depth == 0 and run["pinned"]:
            line += f"  waits on [run]{', '.join(run['pinned'])}[/]"
        _print_tree_line(run["state"], depth, line, con)


def print_api_error(err, con):
    con.print(f"[bold][red]Error:[/] {escape(str(err))}[/] [API status: {err.status}]")

    try:
        job_errors = err.jso["job_errors"]
    except KeyError:
        pass
    else:
        for job_id, msg in job_errors:
            con.print(f"- [job]{job_id}[/]")
            con.print(indent(msg, 2))


# -------------------------------------------------------------------------------


def parse_at_time(string):
    """
    Parses a time for when to run.

    Accepts a full time or a daytime (next occurrence).
    """
    if string == "now":
        return "now"

    if string.startswith("+"):
        return now() + apsis.lib.parse.parse_duration(string[1:])

    try:
        return Time(string)
    except ValueError:
        pass

    try:
        daytime = Daytime(string)
    except ValueError:
        pass
    else:
        # Assume this is today's daytime in the display time zone, unless
        # that has already passed, in which case use tomorrow.
        z = get_display_time_zone()
        date, daytime_now = now() @ z
        return (date if daytime_now < daytime else date + 1, daytime) @ z

    # FIXME: Accept expressions like "1 hour".

    raise ValueError(f"cannot interpret as time: {string}")


def parse_time_span(string: str) -> tuple[Time | None, Time | None]:
    """Parse a time span, with daytimes meaning today in the display zone.

    :param string: START..END with optional endpoints, or a bare START.
    :return: Inclusive start and exclusive end, with None for omitted bounds.
    :raise ValueError: The span is invalid, empty, or reversed.
    """
    start, _, end = string.partition("..")

    time_now = now()

    def parse_bound(part: str) -> Time | None:
        part = part.strip()
        if not part:
            return None
        if part == "now":
            return time_now
        if part.startswith("+"):
            try:
                return time_now + apsis.lib.parse.parse_duration(part[1:])
            except OverflowError:
                # like +1e100 or +nan which ora can't turn into a time
                raise ValueError(f"duration out of range: {part}")
        try:
            return Time(part)
        except (ValueError, OverflowError):
            pass
        try:
            daytime = Daytime(part)
        except ValueError:
            raise ValueError(f"cannot interpret as time: {part}")
        z = get_display_time_zone()
        date, _ = time_now @ z
        try:
            return (date, daytime) @ z
        except NonexistentDateDaytime:
            raise ValueError(f"daytime does not exist today in {z}: {part}")

    since = parse_bound(start)
    until = parse_bound(end)
    if since is None and until is None:
        raise ValueError(f"empty time span: {string!r}")
    if since is not None and until is not None and since >= until:
        raise ValueError(f"time span start must be before end: {string!r}")
    return since, until
