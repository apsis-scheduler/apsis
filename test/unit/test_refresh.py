"""
Tests that reloading jobs refreshes scheduled and waiting runs of changed jobs.
"""

import asyncio
from pathlib import Path
from typing import Any, Coroutine

import ora
import pytest

from apsis.apsis import Apsis, _refresh_runs, reload_jobs
from apsis.config import check
from apsis.jobs import Jobs, load_jobs_dir
from apsis.runs import Instance, RunError
from apsis.sqlite import SqliteDB
from apsis.states import State

# -------------------------------------------------------------------------------


def write_job(
    job_dir: Path,
    *,
    success: bool,
    ready: bool | None,
    params: tuple[str, ...] = (),
    description: str = "",
    dep: bool = False,
) -> None:
    """
    Writes a no-op job whose condition is const `ready`, or has no condition
    if `ready` is none.  With `dep`, a dependency on the job `dep` comes first.
    """
    text = (
        f"params: {list(params)}\n"
        f"metadata:\n  description: '{description}'\n"
        f"program:\n  type: no-op\n  success: {str(success).lower()}\n"
    )
    conds = ["{type: dependency, job_id: dep}"] * dep
    if ready is not None:
        conds.append(f"{{type: const, value: {str(ready).lower()}}}")
    if conds:
        text += "condition:\n" + "".join(f"  - {c}\n" for c in conds)
    (job_dir / "job.yaml").write_text(text)


async def make_apsis(tmp_path: Path) -> tuple[Apsis, SqliteDB]:
    """
    Builds an apsis instance on the jobs and DB in `tmp_path`, creating, on the
    first call, a job whose program fails and whose condition never passes.
    """
    job_dir = tmp_path / "jobs"
    job_dir.mkdir(exist_ok=True)
    db_path = tmp_path / "apsis.db"
    if not db_path.exists():
        write_job(job_dir, success=False, ready=False)
        SqliteDB.create(db_path)
    db = SqliteDB.open(db_path)
    cfg = check(
        {"job_dir": str(job_dir), "database": str(db_path), "waiting": {"max_time": 3600}},
        tmp_path,
    )
    return Apsis(cfg, await load_jobs_dir(job_dir), db), db


async def load_without_refresh(apsis: Apsis, db: SqliteDB, tmp_path: Path) -> None:
    apsis.jobs = Jobs(await load_jobs_dir(tmp_path / "jobs"), db.job_db)


async def finished(apsis: Apsis, run_id: str) -> State:
    while not (state := apsis.run_store.get(run_id)[1].state).finished:
        await asyncio.sleep(0.01)
    return state


def num_waiting(apsis: Apsis) -> int:
    return apsis.get_stats()["tasks"]["num_waiting"]


def run_log(apsis: Apsis, run_id: str) -> list[str]:
    return [r["message"] for r in apsis.get_run_log(run_id)]


async def after_yields(coro: Coroutine[Any, Any, None], steps: int) -> None:
    """
    Awaits `coro` after `steps` event loop steps, so it can land part way
    through a concurrent operation.
    """
    for _ in range(steps):
        await asyncio.sleep(0)
    await coro


@pytest.mark.asyncio
async def test_reload_refreshes_runs(tmp_path):
    apsis, db = await make_apsis(tmp_path)
    waiting = (await apsis.schedule(None, Instance("job", {}))).run_id
    scheduled = (await apsis.schedule(ora.now() + 0.5, Instance("job", {}))).run_id

    # a change that doesn't touch the bound config leaves runs alone
    write_job(tmp_path / "jobs", success=False, ready=False, description="new")
    await reload_jobs(apsis)
    assert "refreshed from job config" not in run_log(apsis, waiting)

    write_job(tmp_path / "jobs", success=True, ready=True)
    await reload_jobs(apsis)
    assert db.run_db.get(scheduled).program.success
    apsis.start_loops()

    assert await asyncio.wait_for(finished(apsis, waiting), 5) == State.success
    assert await asyncio.wait_for(finished(apsis, scheduled), 5) == State.success
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_reload_keeps_runs_it_cant_refresh(tmp_path):
    apsis, _ = await make_apsis(tmp_path)
    _, run = apsis.run_store.get((await apsis.schedule(None, Instance("job", {}))).run_id)
    scheduled = (await apsis.schedule(ora.now() + 3600, Instance("job", {}))).run_id

    write_job(tmp_path / "jobs", success=True, ready=True, params=("date",))
    await reload_jobs(apsis)
    assert run.state == State.waiting
    assert not run.program.success
    assert any("missing" in m for m in run_log(apsis, run.run_id))
    assert num_waiting(apsis) == 1

    await apsis.skip(run)
    with pytest.raises(RunError, match="in state skipped"):
        await apsis.refresh(run)
    await apsis.shut_down()

    # a scheduled run isn't on the schedule until restore
    apsis, db = await make_apsis(tmp_path)
    write_job(tmp_path / "jobs", success=True, ready=True)
    await load_without_refresh(apsis, db, tmp_path)
    _, run = apsis.run_store.get(scheduled)
    with pytest.raises(RunError, match="isn't on the schedule"):
        await apsis.refresh(run)
    assert not db.run_db.get(scheduled).program.success


@pytest.mark.asyncio
@pytest.mark.parametrize("op", ["skip", "start"])
async def test_run_off_the_schedule(tmp_path: Path, op: str) -> None:
    apsis, db = await make_apsis(tmp_path)
    run = await apsis.schedule(ora.now() + 3600, Instance("job", {}))
    # a copy read before the run started still says it's scheduled
    _, stale = apsis.run_store.get(run.run_id)
    await apsis.start(run)

    with pytest.raises(RunError, match="isn't on the schedule"):
        await getattr(apsis, op)(stale)

    assert db.run_db.get(run.run_id).state == State.waiting
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_refresh_restarts_wait_when_job_changes_part_way(tmp_path):
    apsis, db = await make_apsis(tmp_path)
    run = await apsis.schedule(None, Instance("job", {}))
    write_job(tmp_path / "jobs", success=True, ready=False, params=("date",))
    await load_without_refresh(apsis, db, tmp_path)
    unfit = apsis.jobs
    write_job(tmp_path / "jobs", success=True, ready=False)
    await load_without_refresh(apsis, db, tmp_path)

    async def swap_jobs() -> None:
        apsis.jobs = unfit

    # the job stops fitting the run while refresh is cancelling its wait
    results = await asyncio.gather(apsis.refresh(run), swap_jobs(), return_exceptions=True)
    assert isinstance(results[0], RunError)
    assert not run.program.success
    assert num_waiting(apsis) == 1
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_restart_refreshes_runs(tmp_path):
    apsis, _ = await make_apsis(tmp_path)
    waiting = (await apsis.schedule(None, Instance("job", {}))).run_id
    scheduled = (await apsis.schedule(ora.now() + 3600, Instance("job", {}))).run_id
    await apsis.shut_down()

    write_job(tmp_path / "jobs", success=True, ready=False)
    apsis, db = await make_apsis(tmp_path)
    await apsis.restore()
    assert db.run_db.get(waiting).program.success
    assert db.run_db.get(scheduled).program.success
    assert num_waiting(apsis) == 1
    await apsis.shut_down()

    # a run the job no longer fits keeps its config
    write_job(tmp_path / "jobs", success=False, ready=False, params=("date",))
    apsis, db = await make_apsis(tmp_path)
    await apsis.restore()
    assert db.run_db.get(waiting).program.success
    assert any("missing" in m for m in run_log(apsis, waiting))
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_reload_refreshes_run_started_while_reloading(tmp_path):
    apsis, db = await make_apsis(tmp_path)
    await apsis.schedule(None, Instance("job", {}))
    scheduled = (await apsis.schedule(ora.now() + 3600, Instance("job", {}))).run_id

    write_job(tmp_path / "jobs", success=True, ready=False)
    await load_without_refresh(apsis, db, tmp_path)
    _, run = apsis.run_store.get(scheduled)
    # start the scheduled run while the waiting run's refresh yields
    await asyncio.gather(
        _refresh_runs(apsis, frozenset({"job"})), after_yields(apsis.start(run), 1)
    )

    _, run = apsis.run_store.get(scheduled)
    assert run.state == State.waiting
    assert run.program.success
    await apsis.shut_down()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "op, ready, steps, state, errors",
    [
        # refresh restarts the wait before the override cancels it
        ("start", False, 0, State.success, [False, False]),
        # refresh starts a run with no conditions before the override
        ("skip", None, 0, State.success, [False, True]),
        # the override takes the run while refresh is still cancelling its wait
        ("start", False, 3, State.failure, [True, False]),
    ],
)
async def test_refresh_racing_override(tmp_path, op, ready, steps, state, errors):
    apsis, db = await make_apsis(tmp_path)
    run = await apsis.schedule(None, Instance("job", {}))

    write_job(tmp_path / "jobs", success=True, ready=ready)
    await load_without_refresh(apsis, db, tmp_path)
    override = getattr(apsis, op)(run)
    results = await asyncio.gather(
        apsis.refresh(run), after_yields(override, steps), return_exceptions=True
    )

    assert [isinstance(r, RunError) for r in results] == errors
    assert await asyncio.wait_for(finished(apsis, run.run_id), 5) == state
    assert num_waiting(apsis) == 0
    await apsis.shut_down()


@pytest.mark.asyncio
@pytest.mark.parametrize("op", ["refresh", "skip", "start"])
async def test_cancelled_caller_keeps_wait_task(tmp_path, op):
    apsis, db = await make_apsis(tmp_path)
    for steps in range(6):
        run = await apsis.schedule(None, Instance("job", {}))
        write_job(tmp_path / "jobs", success=steps % 2 == 0, ready=False)
        await load_without_refresh(apsis, db, tmp_path)

        # cancel the caller after it has run for this many event loop steps
        task = asyncio.ensure_future(getattr(apsis, op)(run))
        for _ in range(steps):
            await asyncio.sleep(0)
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await asyncio.sleep(0)

        _, waiting = apsis.run_store.query(state=State.waiting)
        assert num_waiting(apsis) == len(list(waiting)), steps
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_refresh_run_whose_dependency_just_finished(tmp_path):
    apsis, db = await make_apsis(tmp_path)
    (tmp_path / "jobs" / "dep.yaml").write_text("program:\n  type: no-op\n")
    write_job(tmp_path / "jobs", success=False, ready=False, dep=True)
    await load_without_refresh(apsis, db, tmp_path)
    run = await apsis.schedule(None, Instance("job", {}))
    dep = await apsis.schedule(ora.now() + 3600, Instance("dep", {}))
    await asyncio.sleep(0.01)

    write_job(tmp_path / "jobs", success=True, ready=False, dep=True)
    await load_without_refresh(apsis, db, tmp_path)
    # the dependency finishes in the same event loop step the refresh starts in
    apsis._transition(dep, State.success, force=True)
    await asyncio.wait_for(apsis.refresh(run), 2)
    assert run.state == State.waiting
    assert run.program.success
    await apsis.shut_down()
