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
from apsis.rerun_changes import apply_changes, check_changes, get_changeable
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
        ({"users": [1]}, "users must be a list of strings"),
        ({"command": "true"}, "command must be a boolean"),
        ({"env": {"path": ENV["path"]}}, "needs both path and pattern"),
        ({"env": {"pattern": ENV["pattern"]}}, "needs both path and pattern"),
        ({"env": ENV | {"path": "/opt/envs/bin/run"}}, r"must be a string with one \{env\}"),
        ({"env": ENV | {"path": "/{env}/{env}"}}, r"must be a string with one \{env\}"),
        ({"env": ENV | {"path": 1}}, r"must be a string with one \{env\}"),
        ({"env": ENV | {"pattern": "["}}, "pattern doesn't compile"),
        ({"env": ENV | {"pattern": 1}}, "pattern doesn't compile"),
    ],
)
def test_bad_config(tmp_path: Path, changes: dict | list, message: str) -> None:
    with pytest.raises(ValueError, match=message):
        check({"rerun": {"changes": changes}}, tmp_path)


@pytest.mark.parametrize(
    "changes", [None, {"users": None, "env": None, "command": None}, {"env": {}}]
)
def test_empty_config(tmp_path: Path, changes: dict | None) -> None:
    cfg = check({"rerun": {"changes": changes}}, tmp_path)
    assert get_changeable(cfg, _run(["/opt/envs/old/bin/run"]), "alice", _program) == {}


def test_users_override(tmp_path: Path) -> None:
    cfg = check({"rerun": {"changes": {"env": ENV}}}, tmp_path)
    # an override is applied after the check and is always a string
    cfg["rerun"]["changes"]["users"] = "alice"
    run = _run(["/opt/envs/old/bin/run"])

    assert get_changeable(cfg, run, "ali", _program) == {}
    with pytest.raises(PermissionError):
        check_changes(cfg, run, {"env": "new"}, "ali", _program)


def test_path_is_literal() -> None:
    env = {"path": "/opt/envs+x/{env}/bin/run.sh", "pattern": "[a-z]+"}
    cfg = {"rerun": {"changes": {"users": ["alice"], "env": env}}}

    def changeable(word: str) -> dict:
        run = Run(Instance("job", {}))
        run.program = BoundProcstarProgram([word], group_id="default")
        return get_changeable(cfg, run, "alice", _program)

    assert changeable("/opt/envs+x/old/bin/run.sh")["env"]["current"] == "old"
    # neither side of the env name is read as a regex
    assert changeable("/opt/envsx/old/bin/run.sh") == {}
    assert changeable("/opt/envs+x/old/bin/run_sh") == {}


class _SelfBoundProgram:
    """A program that binds to itself."""

    def __init__(self, argv: list[str]) -> None:
        self.argv = argv

    def bind(self, _args: dict) -> "_SelfBoundProgram":
        return self


def test_apply_leaves_job_program() -> None:
    cfg = {"rerun": {"changes": {"users": ["alice"], "env": ENV}}}
    program = _SelfBoundProgram(["/opt/envs/old/bin/run", "a"])
    run = Run(Instance("job", {}))
    run.program = program.bind({})

    apply_changes(run, check_changes(cfg, run, {"env": "new"}, "alice", _program))

    assert run.program.argv == ["/opt/envs/new/bin/run", "a"]
    assert program.argv == ["/opt/envs/old/bin/run", "a"]


def _run(argv: list[str]) -> Run:
    run = Run(Instance("job", {}))
    run.program = BoundProcstarProgram(argv, group_id="default")
    return run


def _command_cfg(tmp_path: Path) -> dict:
    changes = {"users": ["alice"], "env": ENV, "command": True}
    return check({"rerun": {"changes": changes}}, tmp_path)


@pytest.mark.parametrize("value", [False, "true", "False"])
def test_command_off(tmp_path: Path, value: bool | str) -> None:
    cfg = _command_cfg(tmp_path)
    # an override is applied after the check and is always a string
    cfg["rerun"]["changes"]["command"] = value
    run = _run(["/opt/envs/old/bin/run"])

    for changes in ({"command": "x"}, {"command": "x", "env": "new"}):
        with pytest.raises(RunError, match="changing the command isn't configured"):
            check_changes(cfg, run, changes, "alice", _program)
    assert list(get_changeable(cfg, run, "alice", _program)) == ["env"]


@pytest.mark.parametrize(
    "command, error, message",
    [
        (None, SchemaError, "command must be a string"),
        (["x"], SchemaError, "command must be a string"),
        ("", RunError, "no program to run"),
        ("  \n ", RunError, "no program to run"),
        ("'' x", RunError, "no program to run"),
        ("x 'a", RunError, "No closing quotation"),
        ("x a\\", RunError, "No escaped character"),
        ("x a\0b", RunError, "nul byte"),
        ("x \ud800", RunError, "surrogates not allowed"),
    ],
)
def test_bad_command(tmp_path: Path, command: object, error: type, message: str) -> None:
    cfg = _command_cfg(tmp_path)
    with pytest.raises(error, match=message):
        check_changes(cfg, _run(["x"]), {"command": command}, "alice", _program)


def test_command_newlines(tmp_path: Path) -> None:
    cfg = _command_cfg(tmp_path)
    command = "x a\nb 'c\nd' e\\\nf"

    record = check_changes(cfg, _run(["x"]), {"command": command}, "alice", _program)

    # only a quoted or backslashed newline stays, and a backslash doesn't join lines
    assert record["command"]["to"] == ["x", "a", "b", "c\nd", "e\nf"]


def test_current_command_splits_back(tmp_path: Path) -> None:
    cfg = _command_cfg(tmp_path)
    argv = ["x", "", " ", "a b", "it's", 'say "y"', "a\nb", "c\\\nd", "$HOME;|&><*?()`", "#e"]
    argv += ["~", "f\\", "\u00e9\u00a0\t\r"]
    current = get_changeable(cfg, _run(argv), "alice", _program)["command"]["current"]

    record = check_changes(cfg, _run(argv), {"command": current}, "alice", _program)

    assert record["command"]["to"] == argv


@pytest.mark.parametrize(
    "changes, message",
    [
        ({"command": "/bin/sh x", "env": "new"}, "doesn't start with"),
        ({"command": "/opt/envs/../bin/run", "env": "new"}, "doesn't start with"),
        ({"command": "/opt/envs/x/bin/run", "env": "New"}, "doesn't match"),
        ({"command": "/opt/envs/x/bin/run", "env": None}, "doesn't match"),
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
async def test_job_loses_command_list(tmp_path: Path) -> None:
    apsis, db, old = await _make_apsis(tmp_path)
    record = _check(apsis, old, command="/bin/x")
    run = await _rerun(apsis, old, "new")
    argv = ["/opt/envs/new/bin/run", "b"]

    apsis.jobs = Jobs(_jobs(_argv_program("b")), db.job_db)
    await apsis.refresh(run)
    assert run.program.argv == argv

    apsis.jobs = Jobs(_jobs({"type": "no-op"}), db.job_db)
    with pytest.raises(RunError, match="has no command list"):
        await apsis.refresh(run)
    assert run.state == State.waiting
    assert run.program.argv == argv

    # the job changed after the request was checked
    new = await apsis.rerun(old, changes=record)
    assert new.state == State.error
    assert new.meta["state_reason"] == f"{new.run_id} has no command list"
    assert "rerun_changes" not in db.run_db.get(new.run_id).meta
    assert "scheduled: now" not in run_log(apsis, new.run_id)
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_job_removed(tmp_path: Path) -> None:
    apsis, db, old = await _make_apsis(tmp_path)
    record = _check(apsis, old, "new")
    apsis.jobs = Jobs(InMemoryJobs([]), db.job_db)

    new = await apsis.rerun(old, changes=record)

    assert new.state == State.error
    assert "rerun_changes" not in db.run_db.get(new.run_id).meta
    assert f"scheduled as rerun of {old.run_id}" in run_log(apsis, new.run_id)
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_refresh_after_job_command_changes(tmp_path: Path) -> None:
    apsis, db, old = await _make_apsis(tmp_path)
    run = await _rerun(apsis, old, "new")
    apsis.jobs = Jobs(_jobs(_argv_program("b", "moved")), db.job_db)

    with pytest.raises(RunError, match=f"can't refresh {run.run_id}: job command of"):
        await apsis.refresh(run)

    assert run.state == State.waiting
    assert run.program.argv == ["/opt/envs/new/bin/run", "a"]
    assert run.meta["rerun_changes"]["env"]["to"] == "new"
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_env_with_command(tmp_path: Path) -> None:
    apsis, _, old = await _make_apsis(tmp_path)
    changes = _check(apsis, old, "new", "/opt/envs/x/bin/run b")

    run = await apsis.rerun(old, user="alice", changes=changes)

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


@pytest.mark.asyncio
async def test_log_leaves_out_old_env_of_edit(tmp_path: Path) -> None:
    apsis, _, old = await _make_apsis(tmp_path)

    run = await _rerun(apsis, old, "new", f"/opt/envs/{'x' * 1000}/bin/run")

    shown = repr("/opt/envs/" + "x" * 90 + "...")
    message = f"scheduled as rerun of {old.run_id} with command {shown} and env new"
    assert message in run_log(apsis, run.run_id)
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_command_changes_only_the_command(tmp_path: Path) -> None:
    apsis, db, _ = await _make_apsis(tmp_path)
    program = _argv_program("a") | {
        "group_id": "other",
        "sudo_user": "someone",
        "timeout": {"duration": 60},
        "stop": {"signal": "SIGINT", "grace_period": 5},
        "resources": {"mem_max_gb": 1},
    }
    job = {
        "program": program,
        "condition": [{"type": "const", "value": False}],
        "action": [{"type": "schedule", "job_id": "job", "if": {"states": ["error"]}}],
    }
    apsis.jobs = Jobs(InMemoryJobs([jso_to_job(job, "job")]), db.job_db)
    old = await apsis.schedule(None, Instance("job", {}))
    await apsis.skip(old)
    plain = await apsis.rerun(old)

    edited = await _rerun(apsis, old, command="/bin/other x")

    assert edited.program.to_jso() == plain.program.to_jso() | {"argv": ["/bin/other", "x"]}
    assert [c.to_jso() for c in edited.conds] == [c.to_jso() for c in plain.conds]
    assert [a.to_jso() for a in edited.actions] == [a.to_jso() for a in plain.actions]
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_edit_holds_after_job_command_changes(tmp_path: Path) -> None:
    apsis, db, old = await _make_apsis(tmp_path)
    record = _check(apsis, old, "new", "/opt/envs/x/bin/run c")
    apsis.jobs = Jobs(_jobs(_argv_program("b", "moved")), db.job_db)

    new = await apsis.rerun(old, changes=record)

    assert new.state == State.waiting
    assert new.program.argv == ["/opt/envs/new/bin/run", "c"]
    assert new.meta["rerun_changes"]["command"]["from"] == ["/opt/envs/old/bin/run", "a"]
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_edit_command_with_run_id(tmp_path: Path) -> None:
    apsis, db, _ = await _make_apsis(tmp_path)
    apsis.jobs = Jobs(_jobs(_argv_program("{{ run_id }}")), db.job_db)
    old = await apsis.schedule(None, Instance("job", {}))
    changeable = get_changeable(apsis.cfg, old, "alice", apsis.get_job_program)
    current = changeable["command"]["current"]
    assert current == f"/opt/envs/old/bin/run {old.run_id}"

    new = await _rerun(apsis, old, command=f"{current} more")

    assert new.state == State.waiting
    assert new.program.argv == ["/opt/envs/old/bin/run", old.run_id, "more"]
    await apsis.shut_down()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "env, command",
    [("new", None), (None, "/bin/other b"), ("new", "/opt/envs/x/bin/run b")],
)
async def test_changed_run_starts_from_job_command(
    tmp_path: Path, env: str | None, command: str | None
) -> None:
    apsis, _, old = await _make_apsis(tmp_path)
    changed = await _rerun(apsis, old, env, command)

    # none of the change to the run is offered or built on
    assert get_changeable(apsis.cfg, changed, "alice", apsis.get_job_program) == {
        "env": {"current": "old", "pattern": "[a-z]+"},
        "command": {"current": "/opt/envs/old/bin/run a"},
    }
    again = await _rerun(apsis, changed, "next")
    assert again.program.argv == ["/opt/envs/next/bin/run", "a"]
    assert again.meta["rerun_changes"]["env"] == {
        "from": "old",
        "to": "next",
        "from_path": "/opt/envs/old/bin/run",
        "path": "/opt/envs/next/bin/run",
    }
    record = _check(apsis, changed, command="/bin/last")
    assert record["command"]["from"] == ["/opt/envs/old/bin/run", "a"]
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_log_line_with_unprintable_old_env(tmp_path: Path) -> None:
    apsis, db, old = await _make_apsis(tmp_path)
    apsis.jobs = Jobs(_jobs(_argv_program("a", "o\nld")), db.job_db)

    run = await _rerun(apsis, old, "new")

    line = f"scheduled as rerun of {old.run_id} with env new instead of 'o\\nld'"
    assert line in run_log(apsis, run.run_id)
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_env_of_other_job_command(tmp_path: Path) -> None:
    apsis, db, _ = await _make_apsis(tmp_path)
    program = {"type": "procstar", "argv": ["/bin/job"], "group_id": "default"}
    apsis.jobs = Jobs(_jobs(program), db.job_db)
    old = await apsis.schedule(None, Instance("job", {}))
    edited = await _rerun(apsis, old, command="/opt/envs/x/bin/run")

    # the job's word isn't the template, though the run's is
    changeable = get_changeable(apsis.cfg, edited, "alice", apsis.get_job_program)
    assert list(changeable) == ["command"]
    with pytest.raises(RunError, match="doesn't start with"):
        _check(apsis, edited, "new")
    await apsis.shut_down()
