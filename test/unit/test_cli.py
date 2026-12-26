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
from apsis.service.client import APIError, Client
from apsis.states import State


@pytest.mark.parametrize("limit", ["0", "-1"])
def test_runs_rejects_limit_below_one(monkeypatch, capsys, limit):
    monkeypatch.setattr("sys.argv", ["apsis", "runs", "--job", "job", "--limit", limit])
    with pytest.raises(SystemExit) as exc:
        apsis.cli.main()
    assert exc.value.code == 1
    assert "--limit must be at least 1" in capsys.readouterr().err


@pytest.mark.parametrize(
    "argv, message",
    [
        (["r1", "--dry-run"], "--dry-run needs --downstream"),
        (["r1", "r2", "--downstream", "everything", "--dry-run"], "--downstream takes one RUN-ID"),
        (
            ["r1", "--downstream", "not-succeeded"],
            "--downstream needs --yes when not on a terminal",
        ),
        (["r1", "--yes"], "--yes needs --downstream"),
        (["r1", "--downstream-only"], "--downstream-only needs --downstream"),
        (["r1", "--exclude", "load"], "--exclude needs --downstream"),
        (
            ["r1", "--downstream", "not-succeeded", "--dry-run", "--yes"],
            "--dry-run can't be used with --yes",
        ),
        (
            ["r1", "--downstream", "not-succeeded", "--dry-run", "--downstream-only"],
            "--dry-run can't be used with --yes or --downstream-only",
        ),
        (
            ["r1", "--downstream", "not-succeeded", "--dry-run", "--env", "new"],
            "--env can't be used with --dry-run",
        ),
        (
            ["r1", "--downstream", "not-succeeded", "--downstream-only", "--yes", "--env", "new"],
            "--env can't be used with --dry-run or --downstream-only",
        ),
        (
            ["r1", "--downstream", "not-succeeded", "--dry-run", "--command", "x"],
            "--command can't be used with --dry-run",
        ),
        (
            ["r1", "--downstream", "not-succeeded", "--downstream-only", "--yes", "--command", "x"],
            "--command can't be used with --dry-run or --downstream-only",
        ),
        (["r1", "r2", "--command", "x"], "--command takes one RUN-ID"),
    ],
)
def test_rerun_downstream_refused(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    argv: list[str],
    message: str,
) -> None:
    # nothing listens here so a missing refusal can't reach a server
    monkeypatch.setenv("APSIS_URL", "http://127.0.0.1:1")
    monkeypatch.setattr("sys.stdin", SimpleNamespace(isatty=lambda: False))
    monkeypatch.setattr("sys.argv", ["apsis", "rerun", *argv])
    with pytest.raises(SystemExit) as exc:
        apsis.cli.main()
    assert exc.value.code == 2
    assert message in capsys.readouterr().err


@pytest.mark.parametrize(
    "choice, included, summary",
    [
        (
            "not-succeeded",
            ["load"],
            "1 of 2 dependents would be rerun with not-succeeded, 2 with everything",
        ),
        (
            "everything",
            ["load", "report"],
            "2 of 2 dependents would be rerun with everything, 1 with not-succeeded",
        ),
    ],
)
def test_rerun_downstream_sends_shown_instances(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    choice: str,
    included: list[str],
    summary: str,
) -> None:
    nodes = []
    # report succeeded, so not-succeeded leaves it out
    for number, (job_id, state) in enumerate(
        [("source", "failure"), ("load", "failure"), ("report", "success")], 1
    ):
        run = Run(Instance(job_id, {"date": "2026-01-02"}))
        run.run_id, run.state = f"r{number}", State[state]
        nodes.append(Node(run.inst, [run], "not-succeeded", parents=[n.inst for n in nodes[:1]]))
    tree = Tree(nodes).to_jso()
    sent = []

    def rerun_batch(*_: object, **kwargs: object) -> dict:
        sent.append(kwargs["include"])
        return {"rerun_batch": {"id": "b4", "planned": 1, "creating": False}}

    monkeypatch.setattr(Client, "get_run_downstream", lambda *_: tree)
    monkeypatch.setattr(Client, "rerun_batch", rerun_batch)
    # nothing listens here so nothing else can reach a server
    monkeypatch.setenv("APSIS_URL", "http://127.0.0.1:1")
    argv = ["apsis", "rerun", "r1", "--downstream", choice, "--yes"]
    monkeypatch.setattr("sys.argv", argv)

    apsis.cli.main()

    assert sent == [[{"job_id": j, "args": {"date": "2026-01-02"}} for j in included]]
    out = rich.text.Text.from_ansi(capsys.readouterr().out).plain
    assert summary in " ".join(out.split())
    assert out.splitlines()[-2:] == [
        "started rerun batch b4 with 1 run",
        "run apsis batch b4 to view",
    ]


@pytest.mark.parametrize(
    "options",
    [
        ["--exclude", "etl/load,price feed"],
        ["--exclude", "etl/load, price feed"],
        ["--exclude", "etl/load", "--exclude", "price feed"],
    ],
)
def test_rerun_downstream_exclude(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], options: list[str]
) -> None:
    # archive failed under a report that succeeded, which the server alone would let it rerun
    jobs = [
        ("source", None, State.failure),
        ("etl/load", "source", State.failure),
        ("price feed", "source", State.failure),
        ("email", "source", State.failure),
        ("report", "etl/load", State.success),
        ("archive", "report", State.failure),
    ]
    nodes = []
    for number, (job_id, parent, state) in enumerate(jobs, 1):
        run = Run(Instance(job_id, {}))
        run.run_id, run.state = f"r{number}", state
        parents = [] if parent is None else [Instance(parent, {})]
        nodes.append(Node(run.inst, [run], "not-succeeded", parents=parents))
    tree = Tree(nodes).to_jso()
    sent = []

    def rerun_batch(*_: object, **kwargs: object) -> dict:
        sent.append(kwargs["include"])
        return {"rerun_batch": {"id": "b6", "planned": 1, "creating": False}}

    monkeypatch.setattr(Client, "get_run_downstream", lambda *_: tree)
    monkeypatch.setattr(Client, "rerun_batch", rerun_batch)
    # nothing listens here so nothing else can reach a server
    monkeypatch.setenv("APSIS_URL", "http://127.0.0.1:1")
    argv = ["apsis", "rerun", "r1", "--downstream", "not-succeeded", "--yes", *options]
    monkeypatch.setattr("sys.argv", argv)

    apsis.cli.main()

    assert sent == [[{"job_id": "email", "args": {}}]]
    out = rich.text.Text.from_ansi(capsys.readouterr().out).plain
    assert out.splitlines()[:8] == [
        "[X] r1 source() failure",
        "  [X] r2 etl/load() failure  excluded",
        "    [+] r5 report() success",
        "      [X] r6 archive() failure  needs etl/load",
        "  [X] r3 price feed() failure  excluded",
        "  [X] r4 email() failure",
        "1 of 5 dependents would be rerun with not-succeeded, 1 with everything",
        "started rerun batch b6 with 1 run",
    ]


@pytest.mark.parametrize("job_id, named", [("no such", "no such"), ("", '""')])
def test_rerun_downstream_exclude_unknown_job(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    job_id: str,
    named: str,
) -> None:
    sent = _fake_api(monkeypatch)
    argv = [
        "apsis",
        "rerun",
        "r1",
        "--downstream",
        "not-succeeded",
        "--yes",
        "--exclude",
        job_id,
    ]
    monkeypatch.setattr("sys.argv", argv)
    with pytest.raises(SystemExit) as exc:
        apsis.cli.main()
    assert exc.value.code == 2
    assert f"--exclude names no dependent of r1: {named}" in capsys.readouterr().err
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


def _fake_api(monkeypatch: pytest.MonkeyPatch) -> list[dict]:
    """Answers requests for a run with nothing downstream and returns the bodies posted."""
    sent = []
    root = {"job_id": "build", "args": {}, "run_ids": ["r1"], "run_id": "r1", "parents": []}
    tree = {
        "root": root | {"state": "success", "state_reason": None},
        "instances": [],
        "counts": {"not-succeeded": 0, "everything": 0},
    }
    reply = {"runs": {"r2": {}}, "rerun_batch": {"id": "b2", "planned": 1, "creating": False}}

    def request(method: str, _url: str, **kw: Any) -> SimpleNamespace:
        if method == "POST":
            sent.append(kw["json"])
        jso = tree if method == "GET" else reply
        return SimpleNamespace(status_code=200, json=lambda: jso)

    monkeypatch.setenv("APSIS_URL", "http://127.0.0.1:1")
    monkeypatch.setattr(apsis.service.client.requests, "request", request)
    return sent


@pytest.mark.parametrize("flags", [[], ["--downstream", "not-succeeded", "--yes"]])
@pytest.mark.parametrize("change, value", [("env", "new"), ("command", "echo 'a b'")])
def test_rerun_change(
    monkeypatch: pytest.MonkeyPatch, flags: list[str], change: str, value: str
) -> None:
    sent = _fake_api(monkeypatch)
    argv = ["apsis", "rerun", "r1", f"--{change}", value, "--format", "json", *flags]
    monkeypatch.setattr("sys.argv", argv)
    apsis.cli.main()
    (body,) = sent
    assert body["changes"] == {change: value}


@pytest.mark.parametrize("flags", [[], ["--downstream", "not-succeeded", "--yes"]])
def test_rerun_change_refused_by_old_server(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], flags: list[str]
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
    monkeypatch.setattr("sys.argv", ["apsis", "rerun", "r1", "--env", "new", *flags])
    with pytest.raises(SystemExit) as exc:
        apsis.cli.main()
    assert exc.value.code == 1
    out = rich.text.Text.from_ansi(capsys.readouterr().out).plain
    assert "this server can't rerun with changes" in " ".join(out.split())
    assert sent == []


@pytest.mark.parametrize(
    "options, described",
    [
        (["--env", "new[/]"], "on env new\\[/]"),
        (["--command", "x"], "with its command edited"),
    ],
)
def test_rerun_change_confirm(
    monkeypatch: pytest.MonkeyPatch, options: list[str], described: str
) -> None:
    sent = _fake_api(monkeypatch)
    asked = []
    monkeypatch.setattr("sys.stdin", SimpleNamespace(isatty=lambda: True))
    monkeypatch.setattr(rich.prompt.Confirm, "ask", lambda q, **_: asked.append(q))
    argv = ["apsis", "rerun", "r1", "--downstream", "not-succeeded", *options]
    monkeypatch.setattr("sys.argv", argv)
    with pytest.raises(SystemExit):
        apsis.cli.main()
    assert asked == [f"rerun the run {described} and 0 dependents?"]
    assert sent == []


@pytest.mark.parametrize("interrupt", [KeyboardInterrupt, EOFError])
def test_rerun_confirm_interrupted(
    monkeypatch: pytest.MonkeyPatch, interrupt: type[BaseException]
) -> None:
    sent = _fake_api(monkeypatch)

    def ask(*_: object, **__: object) -> bool:
        raise interrupt

    monkeypatch.setattr("sys.stdin", SimpleNamespace(isatty=lambda: True))
    monkeypatch.setattr(rich.prompt.Confirm, "ask", ask)
    monkeypatch.setattr("sys.argv", ["apsis", "rerun", "r1", "--downstream", "not-succeeded"])
    with pytest.raises(SystemExit) as exc:
        apsis.cli.main()
    assert exc.value.code == 1
    assert sent == []


# a command with words that look like rich markup
BRACKETS = "x '[/tmp/a]' 'a[b-z]*'"


def _console() -> rich.console.Console:
    return rich.console.Console(theme=apsis.cmdline.THEME, width=200, force_terminal=False)


def test_print_downstream_shows_the_deciding_run() -> None:
    runs = [Run(Instance("source", {})), Run(Instance("source", {}), expected=True)]
    runs[0].run_id, runs[0].state = "r1", State.failure
    # the newest run is only scheduled so the older one decides
    runs[1].run_id, runs[1].state = "r2", State.scheduled
    con = _console()

    with con.capture() as capture:
        tree = Tree([Node(runs[0].inst, runs, "not-succeeded")]).to_jso()
        apsis.cmdline.print_downstream(tree, "not-succeeded", con)

    assert capture.get().splitlines()[0] == "[X] r1 source() failure"


def test_print_run_log_brackets() -> None:
    message = f"scheduled as rerun of r1 with command {BRACKETS!r}"
    con = _console()

    with con.capture() as capture:
        log = [{"timestamp": "2026-01-01T00:00:00Z", "message": message}]
        apsis.cmdline.print_run_log(log, con)

    assert message in capture.get()


def test_print_api_error_brackets() -> None:
    message = f"command of r1 doesn't start with {BRACKETS}"
    con = _console()

    with con.capture() as capture:
        apsis.cmdline.print_api_error(APIError(400, message, {}), con)

    assert message in capture.get()


def test_print_instance_brackets() -> None:
    job_id = "p[q]a[/x]"
    run = {"run_id": "r2", "job_id": job_id, "args": {"path": BRACKETS}, "state": "success"}
    con = _console()

    with con.capture() as capture:
        apsis.cmdline.print_batch_tree(BATCH | {"runs": [run | {"pinned": []}]}, con)

    assert f"{job_id}(path={BRACKETS})" in capture.get()


@pytest.mark.parametrize(
    "verbosity, shown",
    [(0, f"procstar: {BRACKETS}"), (1, "['x', '[/tmp/a]', 'a[b-z]*']")],
)
def test_print_run_brackets(verbosity: int, shown: str) -> None:
    run = {
        "run_id": "r2",
        "job_id": "job",
        "args": {},
        "program": {"type": "procstar", "argv": ["x", "[/tmp/a]", "a[b-z]*"], "str": BRACKETS},
        "conds": [],
        "state": "success",
        "times": {"success": "2026-01-01T00:00:00Z"},
    }
    con = _console()

    with con.capture() as capture:
        apsis.cmdline.print_run(run, con, verbosity=verbosity, similar_runs=[])

    assert shown in capture.get()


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
