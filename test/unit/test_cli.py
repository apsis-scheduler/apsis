from types import SimpleNamespace
from typing import Any

import pytest
import requests
import rich.console
import rich.prompt
import rich.text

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
        (["r1", "r2", "--downstream", "always", "--dry-run"], "--downstream takes one RUN-ID"),
        (["r1", "--downstream", "always"], "--downstream needs --yes when not on a terminal"),
        (["r1", "--yes"], "--yes needs --downstream"),
        (["r1", "--downstream-only"], "--downstream-only needs --downstream"),
        (
            ["r1", "--downstream", "always", "--dry-run", "--yes"],
            "--dry-run can't be used with --yes",
        ),
        (
            ["r1", "--downstream", "always", "--dry-run", "--downstream-only"],
            "--dry-run can't be used with --yes or --downstream-only",
        ),
        (
            ["r1", "--downstream", "always", "--dry-run", "--env", "new"],
            "--env can't be used with --dry-run",
        ),
        (
            ["r1", "--downstream", "always", "--downstream-only", "--yes", "--env", "new"],
            "--env can't be used with --dry-run or --downstream-only",
        ),
        (
            ["r1", "--downstream", "always", "--dry-run", "--command", "x"],
            "--command can't be used with --dry-run",
        ),
        (
            ["r1", "--downstream", "always", "--downstream-only", "--yes", "--command", "x"],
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
            "1 of 2 downstream instances would be rerun with not-succeeded, 2 with always,"
            " 2 with everything",
        ),
        (
            "everything",
            ["load", "report"],
            "2 of 2 downstream instances would be rerun with everything, 1 with not-succeeded,"
            " 2 with always",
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
        nodes.append(Node(run.inst, [run], "always", parents=[n.inst for n in nodes[:1]]))
    tree = Tree(nodes, False).to_jso()
    sent = []

    def rerun_batch(*_: object, **kwargs: object) -> dict:
        sent.append(kwargs["include"])
        return {"rerun_batch": {"id": "b4", "run_ids": ["r4"], "changed": []}}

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


def _fake_api(monkeypatch: pytest.MonkeyPatch) -> list[dict]:
    """Answers requests for a run with nothing downstream and returns the bodies posted."""
    sent = []
    root = {"job_id": "build", "args": {}, "run_ids": ["r1"], "parents": []}
    tree = {
        "root": root | {"state": "success", "state_reason": None},
        "instances": [],
        "counts": {"not-succeeded": 0, "always": 0},
        "truncated": False,
    }
    reply = {"runs": {"r2": {}}, "rerun_batch": {"id": "b2", "run_ids": ["r2"], "changed": []}}

    def request(method: str, _url: str, **kw: Any) -> SimpleNamespace:
        if method == "POST":
            sent.append(kw["json"])
        jso = tree if method == "GET" else reply
        return SimpleNamespace(status_code=200, json=lambda: jso)

    monkeypatch.setenv("APSIS_URL", "http://127.0.0.1:1")
    monkeypatch.setattr(apsis.service.client.requests, "request", request)
    return sent


@pytest.mark.parametrize("flags", [[], ["--downstream", "always", "--yes"]])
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


@pytest.mark.parametrize("flags", [[], ["--downstream", "always", "--yes"]])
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
    argv = ["apsis", "rerun", "r1", "--downstream", "always", *options]
    monkeypatch.setattr("sys.argv", argv)
    with pytest.raises(SystemExit):
        apsis.cli.main()
    assert asked == [f"rerun the run {described} and 0 downstream instances?"]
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
    monkeypatch.setattr("sys.argv", ["apsis", "rerun", "r1", "--downstream", "always"])
    with pytest.raises(SystemExit) as exc:
        apsis.cli.main()
    assert exc.value.code == 1
    assert sent == []


# a command with words that look like rich markup
BRACKETS = "x '[/tmp/a]' 'a[b-z]*'"


def _console() -> rich.console.Console:
    return rich.console.Console(theme=apsis.cmdline.THEME, width=200, force_terminal=False)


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
    inst = {"job_id": "job", "args": {"path": BRACKETS}}
    con = _console()

    with con.capture() as capture:
        apsis.cmdline.print_rerun_batch({"id": "b2", "run_ids": ["r2"], "changed": [inst]}, con)

    assert f"job(path={BRACKETS})" in capture.get()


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
