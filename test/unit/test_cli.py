from collections.abc import Callable
from types import SimpleNamespace
from typing import Any

import pytest
import requests
import rich.console
import rich.prompt
import rich.text
import ujson
import yaml

import apsis.cli
import apsis.cmdline
import apsis.service.client
from apsis.downstream import Node, Tree
from apsis.runs import Instance, Run
from apsis.service.client import APIError
from apsis.states import State
from test.unit.test_downstream import _inst, _node


@pytest.mark.parametrize("limit", ["0", "-1"])
def test_runs_rejects_limit_below_one(monkeypatch, capsys, limit):
    monkeypatch.setattr("sys.argv", ["apsis", "runs", "--job", "job", "--limit", limit])
    with pytest.raises(SystemExit) as exc:
        apsis.cli.main()
    assert exc.value.code == 1
    assert "--limit must be at least 1" in capsys.readouterr().err


def _console() -> rich.console.Console:
    return rich.console.Console(theme=apsis.cmdline.THEME, width=200, force_terminal=False)


def _tree(*jobs: tuple[str, str | None, State]) -> dict:
    """Returns a downstream tree from the API, of each job with its parent and state."""
    nodes = []
    for number, (job_id, parent, state) in enumerate(jobs, 1):
        run = Run(Instance(job_id, {}))
        run.run_id, run.state = f"r{number}", state
        parents = [] if parent is None else [Instance(parent, {})]
        nodes.append(Node(run.inst, [run], "not-succeeded", parents=parents))
    return Tree(nodes).to_jso()


def _fake_api(monkeypatch: pytest.MonkeyPatch, tree: dict | None = None) -> list[dict]:
    """Answers requests for a run and its `tree` and returns the bodies posted."""
    sent = []
    tree = tree or _tree(("build", None, State.success))
    reply = {"runs": {"r2": {}}, "rerun_batch": {"id": "b2", "planned": 1, "creating": False}}

    def request(method: str, _url: str, **kw: Any) -> SimpleNamespace:
        if method == "POST":
            sent.append(kw["json"])
        jso = tree if method == "GET" else reply
        return SimpleNamespace(status_code=200, json=lambda: jso)

    # nothing listens here so nothing else can reach a server
    monkeypatch.setenv("APSIS_URL", "http://127.0.0.1:1")
    monkeypatch.setattr(apsis.service.client.requests, "request", request)
    return sent


def _check_refused(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    argv: list[str],
    message: str,
) -> None:
    """Checks that `apsis rerun` with `argv` is refused with `message`."""
    # nothing listens here so a missing refusal can't reach a server
    monkeypatch.setenv("APSIS_URL", "http://127.0.0.1:1")
    monkeypatch.setattr("sys.stdin", SimpleNamespace(isatty=lambda: False))
    monkeypatch.setattr("sys.argv", ["apsis", "rerun", *argv])
    with pytest.raises(SystemExit) as exc:
        apsis.cli.main()
    assert exc.value.code == 2
    assert message in capsys.readouterr().err


@pytest.mark.parametrize(
    "argv, message",
    [
        (["r1", "--dry-run"], "--dry-run needs --downstream"),
        (["r1", "r2", "--downstream", "everything", "--dry-run"], "--downstream takes one RUN-ID"),
        (
            ["r1", "--downstream", "not-succeeded"],
            "--downstream needs --yes when not on a terminal",
        ),
        (
            ["r1", "--downstream", "not-succeeded", "--dry-run", "--yes"],
            "--dry-run can't be used with --yes",
        ),
    ],
)
def test_rerun_downstream_refused(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    argv: list[str],
    message: str,
) -> None:
    _check_refused(monkeypatch, capsys, argv, message)


def test_rerun_downstream_sends_shown_instances(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    tree = _tree(
        ("source", None, State.failure),
        ("load", "source", State.failure),
        ("report", "source", State.success),
    )
    sent = _fake_api(monkeypatch, tree)
    argv = ["apsis", "rerun", "r1", "--downstream", "everything", "--yes"]
    monkeypatch.setattr("sys.argv", argv)

    apsis.cli.main()

    (body,) = sent
    assert body["downstream"] == "everything"
    assert body["include"] == [{"job_id": j, "args": {}} for j in ("load", "report")]
    out = rich.text.Text.from_ansi(capsys.readouterr().out).plain
    summary = "2 of 2 dependents would be rerun with everything, 1 with not-succeeded"
    assert summary in " ".join(out.split())
    assert out.splitlines()[-2:] == [
        "started rerun batch b2 with 1 run",
        "run apsis batch b2 to view",
    ]


def test_rerun_downstream_exclude(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    # archive failed under a report that succeeded, which the server alone would let it rerun
    tree = _tree(
        ("source", None, State.failure),
        ("etl/load", "source", State.failure),
        ("price feed", "source", State.failure),
        ("email", "source", State.failure),
        ("report", "etl/load", State.success),
        ("archive", "report", State.failure),
    )
    sent = _fake_api(monkeypatch, tree)
    argv = ["apsis", "rerun", "r1", "--downstream", "not-succeeded", "--yes"]
    argv += ["--exclude", "etl/load, price feed"]
    monkeypatch.setattr("sys.argv", argv)

    apsis.cli.main()

    assert [body["include"] for body in sent] == [[{"job_id": "email", "args": {}}]]
    out = rich.text.Text.from_ansi(capsys.readouterr().out).plain
    assert out.splitlines()[:7] == [
        "[X] r1 source() failure",
        "  [X] r2 etl/load() failure  excluded",
        "    [+] r5 report() success",
        "      [X] r6 archive() failure  needs etl/load",
        "  [X] r3 price feed() failure  excluded",
        "  [X] r4 email() failure",
        "1 of 5 dependents would be rerun with not-succeeded, 1 with everything",
    ]


def test_rerun_downstream_exclude_unknown_job(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    sent = _fake_api(monkeypatch)
    argv = ["apsis", "rerun", "r1", "--downstream", "not-succeeded", "--yes"]
    monkeypatch.setattr("sys.argv", [*argv, "--exclude", ""])
    with pytest.raises(SystemExit) as exc:
        apsis.cli.main()
    assert exc.value.code == 2
    assert '--exclude names no dependent of r1: ""' in capsys.readouterr().err
    assert sent == []


def test_rerun_help_lists_downstream_choices(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("COLUMNS", "80")
    monkeypatch.setenv("APSIS_URL", "http://127.0.0.1:1")
    monkeypatch.setattr("sys.argv", ["apsis", "rerun", "--help"])
    with pytest.raises(SystemExit) as exc:
        apsis.cli.main()
    assert exc.value.code == 0
    assert (
        "     --downstream CHOICE  also rerun dependents, CHOICE is one of\n"
        "                            not-succeeded: those that failed, errored or were skipped\n"
    ) in capsys.readouterr().out


def test_rerun_confirm_interrupted(monkeypatch: pytest.MonkeyPatch) -> None:
    sent = _fake_api(monkeypatch)

    def ask(*_: object, **__: object) -> bool:
        raise EOFError

    monkeypatch.setattr("sys.stdin", SimpleNamespace(isatty=lambda: True))
    monkeypatch.setattr(rich.prompt.Confirm, "ask", ask)
    monkeypatch.setattr("sys.argv", ["apsis", "rerun", "r1", "--downstream", "not-succeeded"])
    with pytest.raises(SystemExit) as exc:
        apsis.cli.main()
    assert exc.value.code == 1
    assert sent == []


# a batch as the batches list has it, and as it's read on its own
BATCH = {
    "id": "b7",
    "user": "alice",
    "time": "2026-01-02T03:04:05Z",
    "run_id": "r1",
    "job_id": "source",
    "args": {"date": "2026-01-02"},
    # a batch made with a choice that's since been removed
    "choice": "always",
    "counts": {"error": 1, "skipped": 3, "success": 2},
}
BATCH_RUN = {"run_id": "r7", "job_id": "source", "args": {}, "state": "waiting", "pinned": []}
BATCH_READ = BATCH | {"counts": {"waiting": 1}, "runs": [BATCH_RUN]}


def _fake_batch_api(monkeypatch: pytest.MonkeyPatch, read: dict) -> list[str]:
    """Answers reads with `read` and a cancel with one run, and returns the URLs requested."""
    urls = []

    def request(method: str, url: str, **_: object) -> SimpleNamespace:
        urls.append(url)
        jso = {"run_ids": ["r7"]} if method == "POST" else read
        return SimpleNamespace(status_code=200, json=lambda: jso)

    monkeypatch.setenv("APSIS_URL", "http://127.0.0.1:1")
    monkeypatch.setattr(apsis.service.client.requests, "request", request)
    return urls


@pytest.mark.parametrize(
    "argv, load, read, written",
    [
        (["batch", "b7", "--format", "json"], ujson.loads, BATCH_READ, BATCH_READ),
        (
            ["batch", "b7", "--cancel", "--format", "yaml"],
            yaml.safe_load,
            BATCH_READ,
            {"run_ids": ["r7"]},
        ),
        (
            ["batches", "--format", "json"],
            ujson.loads,
            {"batches": [BATCH], "more": True},
            {"batches": [BATCH], "more": True},
        ),
    ],
)
def test_batch_format(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    argv: list[str],
    load: Callable[[str], Any],
    read: dict,
    written: dict,
) -> None:
    _fake_batch_api(monkeypatch, read)
    asked_on_stderr = []

    def ask(_: str, *, console: rich.console.Console, **__: object) -> bool:
        asked_on_stderr.append(console.stderr)
        return True

    monkeypatch.setattr("sys.stdin", SimpleNamespace(isatty=lambda: True))
    monkeypatch.setattr(rich.prompt.Confirm, "ask", ask)
    monkeypatch.setattr("sys.argv", ["apsis", *argv])

    apsis.cli.main()

    out, err = capsys.readouterr()
    assert load(out) == written
    # only a cancel asks, after showing the batch
    cancel = "--cancel" in argv
    assert asked_on_stderr == ([True] if cancel else [])
    assert ("rerun batch b7" in err) == cancel


def test_batch_cancel_counts_the_skipped_runs(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _fake_batch_api(monkeypatch, BATCH_READ)
    monkeypatch.setattr("sys.argv", ["apsis", "batch", "b7", "--cancel", "--yes"])

    apsis.cli.main()

    assert capsys.readouterr().out.splitlines()[-1] == "skipped 1 run"


@pytest.mark.parametrize(
    "options, reply, query, last",
    [
        (
            [],
            {"batches": [BATCH], "more": False},
            "before=b999999999999999999",
            "b7 source(date=2026-01-02) {time} alice 2 success, 3 skipped, 1 error",
        ),
        (
            ["--before", "b9", "--limit", "1"],
            {"batches": [BATCH], "more": True},
            "before=b9&limit=1",
            "run apsis batches --before b7 --limit 1 to view older batches",
        ),
        ([], {"batches": [], "more": False}, "before=b999999999999999999", "No rerun batches."),
        (
            [
                *("--job", "load", "--job", "day prices", "--state", "failure", "--user", "alice"),
                *("--arg", "date=2026-01-02", "--arg", "note=a b"),
                *("--run", "r7", "--since", "2026-01-01T00:00:00Z"),
                *("--until", "2026-01-02T00:00:00Z"),
            ],
            {"batches": [BATCH], "more": True},
            "before=b999999999999999999&job=load&job=day%20prices&state=failure"
            "&arg=date%3D2026-01-02&arg=note%3Da%20b&user=alice"
            "&run_id=r7&since=2026-01-01T00%3A00%3A00%2B00%3A00"
            "&until=2026-01-02T00%3A00%3A00%2B00%3A00",
            "run apsis batches --before b7 --job load --job 'day prices' --state failure"
            " --arg date=2026-01-02 --arg 'note=a b'"
            " --user alice --run r7 --since 2026-01-01T00:00:00+00:00"
            " --until 2026-01-02T00:00:00+00:00"
            " to view older batches",
        ),
    ],
)
def test_batches(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    options: list[str],
    reply: dict,
    query: str,
    last: str,
) -> None:
    urls = _fake_batch_api(monkeypatch, reply)
    monkeypatch.setattr(apsis.cmdline, "get_console", lambda **_: _console())
    monkeypatch.setattr("sys.argv", ["apsis", "batches", *options])

    apsis.cli.main()

    assert urls == [f"http://127.0.0.1:1/api/v1/rerun_batches?{query}"]
    line = capsys.readouterr().out.splitlines()[-1]
    assert " ".join(line.split()) == last.format(time=apsis.cmdline.format_time(BATCH["time"]))


def test_print_downstream() -> None:
    nodes = [
        _node("root", "failure", parents=("back",)),
        _node("never", "failure", rerun="never"),
        _node("under", "error", parents=("never", "root")),
        _node("done", "success"),
        _node("back", "running"),
    ]
    for i, node in enumerate(nodes):
        node.runs[0].run_id = f"r{i}"
    nodes[2].runs[0].meta["state_reason"] = "timeout"
    nodes[0].waits_on = [_inst("feed")]
    # two instances of one job are one job name
    nodes[2].waits_on = [_inst("feed", date="a"), _inst("feed", date="b"), _inst("prices")]
    con = _console()

    with con.capture() as capture:
        apsis.cmdline.print_downstream(Tree(nodes).to_jso(), "not-succeeded", con)

    assert capture.get().splitlines() == [
        "[X] r0 root() failure  waits on feed outside this rerun",
        "  [X] r1 never() failure  never rerun in bulk",
        "    [!] r2 under() error: timeout  needs never  waits on 2 jobs outside this rerun",
        "  [+] r3 done() success",
        "  [»] r4 back() running",
        "0 of 4 dependents would be rerun with not-succeeded, 1 with everything",
    ]


def test_print_batch_tree() -> None:
    runs = [
        {"run_id": run_id, "job_id": job_id, "args": {}, "state": "success", "pinned": pinned}
        for run_id, job_id, pinned in (
            # r2 isn't listed
            ("r4", "a", ["r2"]),
            ("r5", "b", ["r4"]),
            ("r6", "c", ["r4", "r5"]),
            ("r7", "d", []),
        )
    ]
    batch = BATCH | {"choice": "not-succeeded", "runs": runs, "counts": {"success": 4}}
    con = _console()

    with con.capture() as capture:
        apsis.cmdline.print_batch_tree(batch, con)

    at = apsis.cmdline.format_time(BATCH["time"])
    assert capture.get().splitlines() == [
        f"rerun batch b7: failed dependents of r1, by alice at {at}",
        "4 success",
        "[+] r4 a() success  waits on r2",
        "  [+] r5 b() success",
        "  [+] r6 c() success",
        "[+] r7 d() success",
    ]


@pytest.mark.parametrize(
    "state, line",
    [
        ({"creating": True}, "creating, 1 of 3 runs so far"),
        ({"interrupted": True}, "cut off while being created, 1 of 3 runs exist"),
        (
            {"changed": [{"job_id": j, "args": {}} for j in ("b", "c", "b")]},
            "3 dependents were left alone since they changed, b, c",
        ),
    ],
)
def test_print_batch_status(state: dict, line: str) -> None:
    # a retry is a second run of the instance
    runs = [BATCH_RUN, BATCH_RUN | {"run_id": "r8"}]
    batch = BATCH | {"user": None, "planned": 3, "runs": runs}
    con = _console()

    with con.capture() as capture:
        apsis.cmdline.print_batch_tree(batch | state, con)

    assert capture.get().splitlines()[2] == line


# -------------------------------------------------------------------------------
# rerunning with changes, and showing text that looks like rich markup


@pytest.mark.parametrize(
    "argv, message",
    [
        (
            ["r1", "--downstream", "not-succeeded", "--dry-run", "--env", "new"],
            "--env can't be used with --dry-run",
        ),
        (["r1", "r2", "--command", "x"], "--command takes one RUN-ID"),
    ],
)
def test_rerun_change_refused(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    argv: list[str],
    message: str,
) -> None:
    _check_refused(monkeypatch, capsys, argv, message)


@pytest.mark.parametrize(
    "flags, change, value",
    [([], "env", "new"), (["--downstream", "not-succeeded", "--yes"], "command", "echo 'a b'")],
)
def test_rerun_change(
    monkeypatch: pytest.MonkeyPatch, flags: list[str], change: str, value: str
) -> None:
    sent = _fake_api(monkeypatch)
    argv = ["apsis", "rerun", "r1", f"--{change}", value, "--format", "json", *flags]
    monkeypatch.setattr("sys.argv", argv)
    apsis.cli.main()
    (body,) = sent
    assert body["changes"] == {change: value}


def test_rerun_change_refused_by_old_server(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    sent = _fake_api(monkeypatch)
    request = apsis.service.client.requests.request

    def web_page() -> None:
        raise requests.exceptions.JSONDecodeError("Expecting value", "<html>", 0)

    def request_old(method: str, url: str, **kw: Any) -> Any:
        if url.endswith("/rerun_changes"):
            return SimpleNamespace(status_code=200, json=web_page)
        return request(method, url, **kw)

    monkeypatch.setattr(apsis.service.client.requests, "request", request_old)
    monkeypatch.setattr("sys.argv", ["apsis", "rerun", "r1", "--env", "new"])
    with pytest.raises(SystemExit) as exc:
        apsis.cli.main()
    assert exc.value.code == 1
    out = rich.text.Text.from_ansi(capsys.readouterr().out).plain
    assert "this server can't rerun with changes" in " ".join(out.split())
    assert sent == []


def test_print_brackets() -> None:
    # a command with words that look like rich markup
    brackets = "x '[/tmp/a]' 'a[b-z]*'"
    message = f"scheduled as rerun of r1 with command {brackets!r}"
    job_id = "p[q]a[/x]"
    run = {
        "run_id": "r2",
        "job_id": job_id,
        "args": {"path": brackets},
        "program": {"type": "procstar", "argv": ["x", "[/tmp/a]", "a[b-z]*"], "str": brackets},
        "conds": [],
        "state": "success",
        "times": {"success": "2026-01-01T00:00:00Z"},
        "pinned": [],
    }
    con = _console()

    def shown(print_it: Callable[..., None], *args: Any, **kw_args: Any) -> str:
        with con.capture() as capture:
            print_it(*args, **kw_args)
        return capture.get()

    log = [{"timestamp": "2026-01-01T00:00:00Z", "message": message}]
    assert message in shown(apsis.cmdline.print_run_log, log, con)
    error = APIError(400, message, {})
    assert message in shown(apsis.cmdline.print_api_error, error, con)
    batch = BATCH | {"runs": [run]}
    assert f"{job_id}(path={brackets})" in shown(apsis.cmdline.print_batch_tree, batch, con)
    program = shown(apsis.cmdline.print_run, run, con, verbosity=0, similar_runs=[])
    assert f"procstar: {brackets}" in program
    fields = shown(apsis.cmdline.print_run, run, con, verbosity=1, similar_runs=[])
    assert "['x', '[/tmp/a]', 'a[b-z]*']" in fields
