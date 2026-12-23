import pytest

import apsis.cli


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
