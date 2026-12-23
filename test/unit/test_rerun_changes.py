"""
Tests the config of a rerun with changes, and runs of jobs that change.
"""

from pathlib import Path

import pytest

from apsis.apsis import Apsis
from apsis.config import check
from apsis.jobs import InMemoryJobs, Jobs, jso_to_job
from apsis.rerun_changes import check_changes, get_changeable
from apsis.runs import Instance, Run, RunError
from apsis.sqlite import SqliteDB
from apsis.states import State
from test.unit.test_refresh import run_log

# -------------------------------------------------------------------------------

ENV = {"path": "/opt/envs/{env}/bin/run", "pattern": "[a-z]+"}


@pytest.mark.parametrize(
    "changes, message",
    [
        ({"users": "alice"}, "users must be a list of strings"),
        ({"users": [1]}, "users must be a list of strings"),
        ({"env": {"path": ENV["path"]}}, "needs both path and pattern"),
        ({"env": {"pattern": ENV["pattern"]}}, "needs both path and pattern"),
        ({"env": ENV | {"path": "/opt/envs/bin/run"}}, r"must be a string with one \{env\}"),
        ({"env": ENV | {"path": "/{env}/{env}"}}, r"must be a string with one \{env\}"),
        ({"env": ENV | {"path": 1}}, r"must be a string with one \{env\}"),
        ({"env": ENV | {"pattern": "["}}, "pattern doesn't compile"),
        ({"env": ENV | {"pattern": 1}}, "pattern doesn't compile"),
    ],
)
def test_bad_config(tmp_path: Path, changes: dict, message: str) -> None:
    with pytest.raises(ValueError, match=message):
        check({"rerun": {"changes": changes}}, tmp_path)


@pytest.mark.parametrize("changes", [None, {"users": None, "env": None}, {"env": {}}])
def test_empty_config(tmp_path: Path, changes: dict | None) -> None:
    cfg = check({"rerun": {"changes": changes}}, tmp_path)
    assert get_changeable(cfg, Run(Instance("job", {})), "alice") == {}


def test_users_override(tmp_path: Path) -> None:
    cfg = check({"rerun": {"changes": {"env": ENV}}}, tmp_path)
    # an override is applied after the check and is always a string
    cfg["rerun"]["changes"]["users"] = "alice"
    run = Run(Instance("job", {}))

    assert get_changeable(cfg, run, "ali") == {}
    with pytest.raises(PermissionError):
        check_changes(cfg, run, {"env": "new"}, "ali")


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
    cfg = check(cfg | {"rerun": {"changes": {"users": ["alice"], "env": ENV}}}, tmp_path)
    apsis = Apsis(cfg, _jobs(_argv_program("a")), db)
    old = await apsis.schedule(None, Instance("job", {}))
    await apsis.skip(old)
    return apsis, db, old


async def _rerun(apsis: Apsis, run: Run, env: str) -> Run:
    changes = check_changes(apsis.cfg, run, {"env": env}, "alice")
    return await apsis.rerun(run, changes=changes)


@pytest.mark.asyncio
async def test_job_loses_command_list(tmp_path: Path) -> None:
    apsis, db, old = await _make_apsis(tmp_path)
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

    new = await _rerun(apsis, old, "new")
    assert new.state == State.error
    assert new.meta["state_reason"] == f"{new.run_id} has no command list"
    assert "scheduled: now" not in run_log(apsis, new.run_id)
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_rerun_after_job_command_changes(tmp_path: Path) -> None:
    apsis, db, old = await _make_apsis(tmp_path)
    apsis.jobs = Jobs(_jobs(_argv_program("a", "moved")), db.job_db)

    new = await _rerun(apsis, old, "new")

    assert new.state == State.error
    assert new.meta["state_reason"] == (
        f"job command of {new.run_id} changed, "
        "it starts with /opt/envs/moved/bin/run not /opt/envs/old/bin/run"
    )
    # the errored run has the job's command so it can be changed again
    again = await _rerun(apsis, new, "new")
    assert again.state == State.waiting
    assert again.program.argv == ["/opt/envs/new/bin/run", "a"]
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
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_rerun_of_changed_run(tmp_path: Path) -> None:
    apsis, _, old = await _make_apsis(tmp_path)
    new = await _rerun(apsis, old, "new")
    await apsis.skip(new)

    again = await _rerun(apsis, new, "next")

    assert again.state == State.waiting
    assert again.program.argv == ["/opt/envs/next/bin/run", "a"]
    assert again.meta["rerun_changes"]["env"] == {
        "from": "new",
        "to": "next",
        "from_path": "/opt/envs/old/bin/run",
        "path": "/opt/envs/next/bin/run",
    }
    await apsis.shut_down()
