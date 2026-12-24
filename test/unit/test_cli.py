import pytest

import apsis.cli
from apsis.downstream import Node, Tree
from apsis.runs import Instance, Run
from apsis.service.client import Client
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
    assert summary in " ".join(capsys.readouterr().out.split())
