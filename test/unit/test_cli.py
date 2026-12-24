from types import SimpleNamespace
from typing import Any

import pytest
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
