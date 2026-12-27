"""
Tests the config of a rerun with changes, and runs of jobs that change.
"""

from pathlib import Path

import pytest

from apsis.apsis import Apsis
from apsis.config import check
from apsis.exc import SchemaError
from apsis.jobs import InMemoryJobs, Jobs, jso_to_job
from apsis.lib.json import nkey
from apsis.program.base import Program
from apsis.program.procstar.agent import BoundProcstarProgram
from apsis.rerun_changes import check_changes, get_changeable
from apsis.runs import Instance, Run, RunError
from apsis.sqlite import SqliteDB
from apsis.states import State
from test.unit.test_refresh import run_log

# -------------------------------------------------------------------------------

ENV = {"path": "/opt/envs/{env}/bin/run", "pattern": "[a-z]+"}


def _program(run: Run) -> Program:
    """Stands in for a job that binds the program the run has."""
    return run.program


@pytest.mark.parametrize(
    "changes, message",
    [
        (["alice"], "rerun.changes must be a mapping"),
        ({"env": "x"}, "rerun.changes.env must be a mapping"),
        ({"users": "alice"}, "users must be a list of strings"),
        ({"command": "true"}, "command must be a boolean"),
        ({"env": {"path": ENV["path"]}}, "needs both path and pattern"),
        ({"env": ENV | {"path": "/opt/envs/bin/run"}}, r"must be a string with one \{env\}"),
        ({"env": ENV | {"pattern": "["}}, "pattern doesn't compile"),
    ],
)
def test_bad_config(tmp_path: Path, changes: dict | list, message: str) -> None:
    with pytest.raises(ValueError, match=message):
        check({"rerun": {"changes": changes}}, tmp_path)


def test_empty_config(tmp_path: Path) -> None:
    cfg = check({"rerun": {"changes": None}}, tmp_path)
    # nothing is offered to a listed user
    cfg["rerun"]["changes"]["users"] = ["alice"]
    assert get_changeable(cfg, _run(["/opt/envs/old/bin/run"]), "alice", _program) == {}


def test_users_override(tmp_path: Path) -> None:
    cfg = check({"rerun": {"changes": {"env": ENV}}}, tmp_path)
    # an override is applied after the check and is always a string
    cfg["rerun"]["changes"]["users"] = "alice"
    run = _run(["/opt/envs/old/bin/run"])

    assert get_changeable(cfg, run, "ali", _program) == {}
    with pytest.raises(PermissionError):
        check_changes(cfg, run, {"env": "new"}, "ali", _program)


def _run(argv: list[str]) -> Run:
    run = Run(Instance("job", {}))
    run.program = BoundProcstarProgram(argv, group_id="default")
    return run


def _command_cfg(tmp_path: Path) -> dict:
    changes = {"users": ["alice"], "env": ENV, "command": True}
    return check({"rerun": {"changes": changes}}, tmp_path)


def test_command_off(tmp_path: Path) -> None:
    cfg = _command_cfg(tmp_path)
    # an override is applied after the check and is always a string
    cfg["rerun"]["changes"]["command"] = "true"
    run = _run(["/opt/envs/old/bin/run"])

    for changes in ({"command": "x"}, {"command": "x", "env": "new"}):
        with pytest.raises(RunError, match="changing the command isn't configured"):
            check_changes(cfg, run, changes, "alice", _program)
    assert list(get_changeable(cfg, run, "alice", _program)) == ["env"]


@pytest.mark.parametrize(
    "command, error, message",
    [
        (None, SchemaError, "command must be a string"),
        ("'' x", RunError, "no program to run"),
        ("x 'a", RunError, "No closing quotation"),
        ("x a\0b", RunError, "nul byte"),
        # the quote is never closed, so splitting it would give another error
        ("x '".ljust(100_001, "y"), RunError, "longer than 100000 characters"),
    ],
)
def test_bad_command(tmp_path: Path, command: object, error: type, message: str) -> None:
    cfg = _command_cfg(tmp_path)
    with pytest.raises(error, match=message):
        check_changes(cfg, _run(["x"]), {"command": command}, "alice", _program)


@pytest.mark.parametrize(
    "command, words",
    [
        # a single quote inside double quotes opens nothing
        ("x \"'\" \\\n--b 'c'", ["x", "'", "--b", "c"]),
        ('x "cost > \\$5" "\\`a\\`"', ["x", "cost > $5", "`a`"]),
    ],
)
def test_split_like_shell(tmp_path: Path, command: str, words: list[str]) -> None:
    cfg = _command_cfg(tmp_path)

    record = check_changes(cfg, _run(["x"]), {"command": command}, "alice", _program)

    assert record["command"]["to"] == words


def test_current_command_splits_back(tmp_path: Path) -> None:
    cfg = _command_cfg(tmp_path)
    argv = ["x", "", " ", "a b", "it's", 'say "y"', "a\nb", "c\\\nd", "$HOME;|&><*?()`", "#e"]
    argv += ["~", "f\\", "\u00e9\u00a0\t\r"]
    current = get_changeable(cfg, _run(argv), "alice", _program)["command"]["current"]

    record = check_changes(cfg, _run(argv), {"command": current}, "alice", _program)

    assert record["command"]["to"] == argv
    # the longest command allowed
    check_changes(cfg, _run(argv), {"command": "x ".ljust(100_000, "y")}, "alice", _program)


@pytest.mark.parametrize(
    "changes, message",
    [
        (
            {"command": "/bin/sh x", "env": "new"},
            "^edited command of .* doesn't start with .*, so its env can't be changed: /bin/sh$",
        ),
        ({"command": "/opt/envs/x/bin/run", "env": "New"}, "doesn't match"),
    ],
)
def test_env_with_command_refused(tmp_path: Path, changes: dict, message: str) -> None:
    cfg = _command_cfg(tmp_path)
    # the job's command would pass, so it's the edited one that's checked
    run = _run(["/opt/envs/old/bin/run"])

    with pytest.raises(RunError, match=message):
        check_changes(cfg, run, changes, "alice", _program)


def _jobs(program: dict) -> InMemoryJobs:
    cond = {"type": "const", "value": False}
    return InMemoryJobs([jso_to_job({"program": program, "condition": [cond]}, "job")])


def _argv_program(arg: str, env: str = "old") -> dict:
    argv = [f"/opt/envs/{env}/bin/run", arg]
    return {"type": "procstar", "argv": argv, "group_id": "default"}


async def _make_apsis(tmp_path: Path) -> tuple[Apsis, SqliteDB, Run]:
    """Returns an apsis and a skipped run of its job."""
    db_path = tmp_path / "apsis.db"
    SqliteDB.create(db_path)
    db = SqliteDB.open(db_path)
    cfg = {"job_dir": str(tmp_path), "database": str(db_path)}
    changes = {"users": ["alice"], "env": ENV, "command": True}
    cfg = check(cfg | {"rerun": {"changes": changes}}, tmp_path)
    apsis = Apsis(cfg, _jobs(_argv_program("a")), db)
    old = await apsis.schedule(None, Instance("job", {}))
    await apsis.skip(old)
    return apsis, db, old


def _check(apsis: Apsis, run: Run, env: str | None = None, command: str | None = None) -> dict:
    """Returns the record of a change that alice requests."""
    changes = nkey("env", env) | nkey("command", command)
    return check_changes(apsis.cfg, run, changes, "alice", apsis.get_job_program)


async def _rerun(apsis: Apsis, run: Run, env: str | None = None, command: str | None = None) -> Run:
    return await apsis.rerun(run, changes=_check(apsis, run, env, command))


@pytest.mark.asyncio
async def test_refresh_after_job_changes(tmp_path: Path) -> None:
    apsis, db, old = await _make_apsis(tmp_path)
    record = _check(apsis, old, command="/bin/x")
    run = await _rerun(apsis, old, "new")
    argv = ["/opt/envs/new/bin/run", "b"]

    apsis.jobs = Jobs(_jobs(_argv_program("b")), db.job_db)
    await apsis.refresh(run)
    assert run.program.argv == argv

    apsis.jobs = Jobs(_jobs(_argv_program("c", "moved")), db.job_db)
    with pytest.raises(RunError, match=f"can't refresh {run.run_id}: job command of"):
        await apsis.refresh(run)
    apsis.jobs = Jobs(_jobs({"type": "no-op"}), db.job_db)
    with pytest.raises(RunError, match="has no command list"):
        await apsis.refresh(run)
    assert run.state == State.waiting
    assert run.program.argv == argv
    assert run.meta["rerun_changes"]["env"]["to"] == "new"

    # the job changed after the request was checked
    new = await apsis.rerun(old, changes=record)
    assert new.state == State.error
    assert new.meta["state_reason"] == f"{new.run_id} has no command list"
    assert "rerun_changes" not in db.run_db.get(new.run_id).meta
    assert "scheduled: now" not in run_log(apsis, new.run_id)
    assert f"scheduled as rerun of {old.run_id}" in run_log(apsis, new.run_id)
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_env_with_command(tmp_path: Path) -> None:
    apsis, db, old = await _make_apsis(tmp_path)
    changes = _check(apsis, old, "new", "/opt/envs/x/bin/run b")
    # the edit holds though the job's command changes after the request was checked
    apsis.jobs = Jobs(_jobs(_argv_program("c", "moved")), db.job_db)

    run = await apsis.rerun(old, user="alice", changes=changes)

    assert run.state == State.waiting
    assert run.program.argv == ["/opt/envs/new/bin/run", "b"]
    env = {"from": "x", "to": "new", "from_path": "/opt/envs/x/bin/run"}
    assert run.meta["rerun_changes"] == {
        "user": "alice",
        "command": {"from": ["/opt/envs/old/bin/run", "a"], "to": ["/opt/envs/x/bin/run", "b"]},
        "env": env | {"path": "/opt/envs/new/bin/run"},
    }
    assert (
        f"scheduled as rerun of {old.run_id} "
        "with command '/opt/envs/x/bin/run b' and env new by alice"
    ) in run_log(apsis, run.run_id)
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_log_cuts_long_command(tmp_path: Path) -> None:
    apsis, _, old = await _make_apsis(tmp_path)

    run = await _rerun(apsis, old, command="/bin/x 'a\nb' " + "y" * 200)

    shown = repr("/bin/x 'a\nb' " + "y" * 87 + "...")
    message = f"scheduled as rerun of {old.run_id} with command {shown}"
    assert message in run_log(apsis, run.run_id)
    assert run.meta["rerun_changes"]["command"]["to"] == ["/bin/x", "a\nb", "y" * 200]
    await apsis.shut_down()
