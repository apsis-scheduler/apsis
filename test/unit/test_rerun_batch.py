"""
Tests creating a rerun batch while other things happen.
"""

import asyncio
from collections.abc import AsyncIterator
from pathlib import Path
import sqlite3
import time
from types import SimpleNamespace
from typing import Any

import ora
import pytest
import rich.console
from sanic.request import RequestParameters
import ujson

from apsis.apsis import Apsis
from apsis.cmdline import THEME, format_time, print_batch_tree
from apsis.cond.base import ConstantCondition
from apsis.cond.dependency import Dependency, PinnedDependency
from apsis.config import check
from apsis.downstream import Batch, Tree, get_tree
from apsis.jobs import InMemoryJobs, Jobs, Retry, jso_to_job
from apsis.runs import Instance, Run, RunError
from apsis.service import api
from apsis.sqlite import SqliteDB
from apsis.states import State
from test.unit.test_refresh import finished, run_log

# -------------------------------------------------------------------------------

NO_OP = {"type": "no-op"}


def _chain(b_program: dict = NO_OP, c_upstream: str = "b") -> InMemoryJobs:
    """Returns jobs a, b which depends on a, and c which depends on `c_upstream`."""
    conds = {
        "a": (NO_OP, {"type": "const", "value": False}),
        "b": (b_program, {"type": "dependency", "job_id": "a"}),
        "c": (NO_OP, {"type": "dependency", "job_id": c_upstream}),
    }
    return InMemoryJobs(
        [jso_to_job({"program": dict(p), "condition": [c]}, j) for j, (p, c) in conds.items()]
    )


async def _make_apsis(
    tmp_path: Path, lookback: float | None = None
) -> tuple[Apsis, SqliteDB, list[Run]]:
    """Returns an apsis with skipped runs of a, b and c."""
    db_path = tmp_path / "apsis.db"
    SqliteDB.create(db_path)
    db = SqliteDB.open(db_path)
    cfg = check(
        {"job_dir": str(tmp_path), "database": str(db_path), "runs": {"lookback": lookback}},
        tmp_path,
    )
    apsis = Apsis(cfg, _chain(), db)
    runs = [await apsis.schedule(None, Instance(j, {})) for j in "abc"]
    for run in runs:
        await apsis.skip(run)
    return apsis, db, runs


async def _make_succeeded(
    tmp_path: Path, upstream: dict[str, str], failed: str = ""
) -> tuple[Apsis, dict[str, Run]]:
    """Returns runs of a and of jobs depending on `upstream`, succeeded unless in `failed`."""
    apsis, db, _ = await _make_apsis(tmp_path)
    conds = {"a": [{"type": "const", "value": False}]} | {
        j: [{"type": "dependency", "job_id": u} for u in ups] for j, ups in upstream.items()
    }
    jobs = [jso_to_job({"program": dict(NO_OP), "condition": c}, j) for j, c in conds.items()]
    apsis.jobs = Jobs(InMemoryJobs(jobs), db.job_db)
    runs = {j: await apsis.schedule(None, Instance(j, {})) for j in conds}
    # downstream first, so none is skipped for its upstream
    for job_id, run in reversed(runs.items()):
        await apsis.skip(run)
        if job_id not in failed:
            await apsis.mark(run, State.success)
    return apsis, runs


async def _leave_unfinished(apsis: Apsis, run: Run) -> None:
    """Leaves an unfinished run of the instance of `run` behind a newer finished one."""
    await apsis.rerun(run, time=ora.now() + 3600)
    await apsis.skip(await apsis.rerun(run))


def _leave_unfinished_after_tree(monkeypatch: pytest.MonkeyPatch, apsis: Apsis, run: Run) -> None:
    """Leaves `run` unfinished once the tree is built."""

    async def build(*args: Any) -> Tree:
        tree = await get_tree(*args)
        await _leave_unfinished(apsis, run)
        return tree

    monkeypatch.setattr("apsis.apsis.get_tree", build)


def _make_unreadable(db: SqliteDB, run_id: str) -> None:
    """Gives the stored run `run_id` a program type that can't be decoded."""
    # each use of db.conn rolls back what's pending
    conn = db.conn
    conn.execute("UPDATE runs SET program = ? WHERE run_id = ?", ('{"type": "gone"}', run_id))
    conn.commit()


async def _created(apsis: Apsis, batch: Batch) -> Batch:
    """Returns `batch` once all its runs are created."""
    deadline = time.monotonic() + 10
    while apsis.is_creating(batch.batch_id):
        assert time.monotonic() < deadline, f"{batch.batch_id} is still being created"
        await _loop_steps(1)
    return batch


async def _create(apsis: Apsis, run: Run, choice: str, **kw_args: Any) -> Batch:
    """Reruns `run` as a batch and returns it once all its runs are created."""
    return await _created(apsis, await apsis.rerun_batch(run, choice, **kw_args))


def _hold_creation(
    monkeypatch: pytest.MonkeyPatch, apsis: Apsis, job_id: str
) -> tuple[asyncio.Event, asyncio.Event]:
    """Holds creation before the run of `job_id`, returning events set when held and to release."""
    held, release = asyncio.Event(), asyncio.Event()
    rerun = apsis.rerun

    async def hold(run: Run, **kw_args: Any) -> Run:
        if run.inst.job_id == job_id:
            held.set()
            await release.wait()
        return await rerun(run, **kw_args)

    monkeypatch.setattr(apsis, "rerun", hold)
    return held, release


def _job_runs(apsis: Apsis, job_id: str) -> set[str]:
    return {r.run_id for r in apsis.run_store.query(job_id=job_id)[1]}


async def _add_later(apsis: Apsis, batch_id: str, run: Run) -> Run:
    """Reruns `run` in an hour as a run of batch `batch_id`, as a retry would."""
    meta = {"rerun_batch": {"id": batch_id}}
    return await apsis.rerun(run, time=ora.now() + 3600, meta=meta)


def _batch_run_ids(apsis: Apsis, batch_id: str) -> list[str]:
    return [r["run_id"] for r in apsis.get_batch(batch_id)["runs"]]


async def _first_message(apsis: Apsis, job_id: str) -> None:
    """Returns at the first event loop step after a run of `job_id` changes."""
    with apsis.run_store.publisher.subscription(Instance(job_id, {})) as sub:
        await anext(sub)


async def _next_scheduled(sub: AsyncIterator[Any]) -> None:
    """Returns once `sub` says that a run is scheduled."""
    while (await anext(sub)).state != State.scheduled:
        pass


async def _loop_steps(count: int) -> None:
    """Returns after `count` event loop steps."""
    for _ in range(count):
        await asyncio.sleep(0)


@pytest.mark.asyncio
@pytest.mark.parametrize("change", ["rerun", "finished", "archived"])
async def test_instance_changed_while_creating(tmp_path: Path, change: str) -> None:
    apsis, db, (a, b, c) = await _make_apsis(tmp_path)

    async def change_b() -> set[str]:
        """Changes the runs of b and returns the ones there should be."""
        # the batch yields after creating its run of a
        await _first_message(apsis, "a")
        if change == "archived":
            db.archive(tmp_path / "archive.db", [b.run_id])
            return set()
        other = await apsis.rerun(b, time=ora.now() + 3600)
        if change == "finished":
            await apsis.skip(other)
        return {b.run_id, other.run_id}

    b_runs, batch = await asyncio.gather(change_b(), _create(apsis, a, "not-succeeded"))

    (new_a,) = batch.run_ids
    assert batch.changed == [Instance("b", {}), Instance("c", {})]
    assert _job_runs(apsis, "b") == b_runs
    # c didn't succeed and nor did b, so it needs b
    assert _job_runs(apsis, "c") == {c.run_id}
    log = run_log(apsis, new_a)
    assert "not rerunning c(), it can't be rerun now" in log
    # an instance left alone doesn't stop the batch
    assert not any("stopped part way" in m for m in log)
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_instance_whose_newest_run_cannot_be_read(tmp_path: Path) -> None:
    apsis, db, (a, _, c) = await _make_apsis(tmp_path)
    _make_unreadable(db, c.run_id)

    batch = await _create(apsis, a, "not-succeeded")

    assert [apsis.run_store.get(r)[1].inst.job_id for r in batch.run_ids] == ["a", "b"]
    assert batch.changed == [Instance("c", {})]
    assert "not rerunning c(), it can't be rerun now" in run_log(apsis, batch.run_ids[0])
    await apsis.shut_down()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "include, succeeded, rerun, left",
    [
        # b succeeded, so not-succeeded leaves it out, which doesn't stop c
        ("bc", "b", "ac", "b"),
        # b isn't named and didn't succeed, so c is missing its parent
        ("c", "", "a", "c"),
        # there's no d or e in the tree
        ("bde", "", "ab", "de"),
    ],
)
async def test_named_instance_not_rerun(
    tmp_path: Path, include: str, succeeded: str, rerun: str, left: str
) -> None:
    apsis, _, (a, b, _) = await _make_apsis(tmp_path)
    if succeeded:
        await apsis.mark(b, State.success)

    batch = await _create(apsis, a, "not-succeeded", include={Instance(j, {}) for j in include})

    assert [apsis.run_store.get(r)[1].inst.job_id for r in batch.run_ids] == list(rerun)
    assert apsis.get_batch(batch.batch_id)["changed"] == [{"job_id": j, "args": {}} for j in left]
    log = run_log(apsis, batch.run_ids[0])
    assert all(f"not rerunning {j}(), it can't be rerun now" in log for j in left)
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_scheduled_run_of_the_scheduler_refuses_only_if_asked_about(tmp_path: Path) -> None:
    apsis, _, (a, _, _) = await _make_apsis(tmp_path)
    ahead = await apsis.schedule(ora.now() + 3600, Instance("a", {}), expected=True)

    with pytest.raises(RunError, match=f"has a run in flight, {ahead.run_id}$"):
        await apsis.rerun_batch(ahead, "not-succeeded")
    batch = await _create(apsis, a, "not-succeeded")

    assert len(batch.run_ids) == 3
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_batch_downstream_of_one_being_created_refuses(tmp_path: Path) -> None:
    apsis, _, (a, b, _) = await _make_apsis(tmp_path)
    first = asyncio.ensure_future(_create(apsis, a, "not-succeeded"))
    # the first is still building its tree
    await _loop_steps(7)

    with pytest.raises(RunError) as refusal:
        await apsis.rerun_batch(b, "not-succeeded")

    batch = await first
    assert str(refusal.value) == f"b() is already being rerun in rerun batch {batch.batch_id}"
    assert len(batch.run_ids) == 3
    assert len(_job_runs(apsis, "b")) == 2
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_batch_from_a_planned_instance_refuses(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    apsis, _, (a, b, _) = await _make_apsis(tmp_path)
    held, release = _hold_creation(monkeypatch, apsis, "b")
    first = await apsis.rerun_batch(a, "not-succeeded")
    await held.wait()

    refused = rf"^b\(\) is already being rerun in rerun batch {first.batch_id}$"
    with pytest.raises(RunError, match=refused):
        # if accepted it'd be held too, so give up on it
        await asyncio.wait_for(apsis.rerun_batch(b, "not-succeeded"), 5)

    release.set()
    assert len((await _created(apsis, first)).run_ids) == 3
    # once created it holds nothing
    await apsis.cancel_batch(first.batch_id)
    assert len((await _create(apsis, b, "not-succeeded")).run_ids) == 2
    await apsis.shut_down()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "upstream, rerun_root, hold, created, left",
    [
        ({"a": "", "x": "", "d": "ax", "e": "d"}, True, "d", ("ade", "x"), "de"),
        # a batch that reruns only dependents leaves its root to the other batch
        ({"x": "", "a": "x", "d": "a", "e": "d"}, False, "e", ("de", "xa"), "e"),
    ],
)
async def test_planned_dependent_is_left_alone(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    upstream: dict[str, str],
    rerun_root: bool,
    hold: str,
    created: tuple[str, str],
    left: str,
) -> None:
    apsis, db, _ = await _make_apsis(tmp_path)
    never = {"type": "const", "value": False}
    conds = {
        j: [{"type": "dependency", "job_id": u} for u in ups] or [dict(never)]
        for j, ups in upstream.items()
    }
    jobs = [jso_to_job({"program": dict(NO_OP), "condition": c}, j) for j, c in conds.items()]
    apsis.jobs = Jobs(InMemoryJobs(jobs), db.job_db)
    runs = {j: await apsis.schedule(None, Instance(j, {})) for j in upstream}
    for run in reversed(runs.values()):
        await apsis.skip(run)
    held, release = _hold_creation(monkeypatch, apsis, hold)
    first = await apsis.rerun_batch(runs["a"], "not-succeeded", rerun_root=rerun_root)
    await held.wait()

    second = await _create(apsis, runs["x"], "not-succeeded")

    assert [apsis.run_store.get(r)[1].inst.job_id for r in second.run_ids] == list(created[1])
    assert second.changed == [Instance(j, {}) for j in left]
    release.set()
    await _created(apsis, first)
    assert [apsis.run_store.get(r)[1].inst.job_id for r in first.run_ids] == list(created[0])
    assert first.changed == []
    await apsis.shut_down()


@pytest.mark.asyncio
@pytest.mark.parametrize("rerun_root", [True, False])
@pytest.mark.parametrize("steps", [4, 15])
async def test_rerun_while_building_the_tree_refuses(
    tmp_path: Path, caplog: pytest.LogCaptureFixture, steps: int, rerun_root: bool
) -> None:
    apsis, _, (a, _, _) = await _make_apsis(tmp_path)
    task = asyncio.ensure_future(apsis.rerun_batch(a, "not-succeeded", rerun_root=rerun_root))
    await _loop_steps(steps)
    other = await apsis.rerun(a)

    with pytest.raises(RunError, match=rf"^a\(\) has a run in flight, {other.run_id}$"):
        await task

    assert [len(_job_runs(apsis, j)) for j in "abc"] == [2, 1, 1]
    # a refusal isn't logged like a failed task
    assert not any(r.exc_info for r in caplog.records)
    # the refusal freed the instance
    await apsis.skip(other)
    assert (await apsis.rerun_batch(a, "not-succeeded", rerun_root=rerun_root)).run_ids
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_unfinished_run_behind_a_finished_one_refuses(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    apsis, _, (a, _, _) = await _make_apsis(tmp_path)
    batch = await _create(apsis, a, "not-succeeded")
    later = await apsis.rerun(a)
    await apsis.skip(await apsis.rerun(a))
    # a refused request builds no tree
    monkeypatch.setattr("apsis.apsis.get_tree", None)

    # the newest of the unfinished runs is named
    with pytest.raises(RunError, match=f"has a run in flight, {later.run_id}$"):
        await apsis.rerun_batch(a, "not-succeeded")
    await apsis.skip(later)
    with pytest.raises(RunError, match=f"in rerun batch {batch.batch_id}$"):
        await apsis.rerun_batch(a, "not-succeeded")
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_dependent_in_flight_is_left_alone(tmp_path: Path) -> None:
    apsis, _, (a, b, _) = await _make_apsis(tmp_path)
    busy = await apsis.rerun(b)

    batch = await _create(apsis, a, "not-succeeded", include={Instance(j, {}) for j in "bc"})

    assert [apsis.run_store.get(r)[1].inst.job_id for r in batch.run_ids] == ["a", "c"]
    assert batch.changed == [Instance("b", {})]
    assert _job_runs(apsis, "b") == {b.run_id, busy.run_id}
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_dependent_with_an_older_unfinished_run_is_left_alone(tmp_path: Path) -> None:
    apsis, _, (a, b, _) = await _make_apsis(tmp_path)
    first = await _create(apsis, b, "not-succeeded")
    # the newest run of b is now a finished one
    await apsis.skip(await apsis.rerun(b))

    batch = await _create(apsis, a, "not-succeeded")

    # the tree has b as in flight, so it isn't about to be rerun
    assert batch.changed == []
    unfinished = apsis.run_store.query(job_id="b", state=State.waiting)[1]
    assert [r.run_id for r in unfinished] == first.run_ids[:1]
    await apsis.shut_down()


@pytest.mark.asyncio
@pytest.mark.parametrize("rerun_root, rerun", [(True, "af"), (False, "f")])
async def test_instances_below_one_left_alone(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, rerun_root: bool, rerun: str
) -> None:
    upstream = {"b": "a", "c": "b", "d": "c", "e": "d", "f": "a"}
    apsis, runs = await _make_succeeded(tmp_path, upstream)
    # the tree doesn't see b as in flight
    _leave_unfinished_after_tree(monkeypatch, apsis, runs["b"])

    batch = await _create(apsis, runs["a"], "everything", rerun_root=rerun_root)

    assert [apsis.run_store.get(r)[1].inst.job_id for r in batch.run_ids] == list(rerun)
    assert batch.changed == [Instance(j, {}) for j in "bcde"]
    await apsis.shut_down()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failed, rerun, left",
    [
        # d succeeded, so it needs b and e
        ("", "ae", "bd"),
        # d didn't succeed and b did, so d doesn't need b
        ("de", "aed", "b"),
    ],
)
async def test_instance_with_one_parent_left_alone(
    tmp_path: Path, failed: str, rerun: str, left: str
) -> None:
    # a didn't succeed, so a started run of b stays waiting
    apsis, runs = await _make_succeeded(tmp_path, {"b": "a", "e": "a", "d": "be"}, "a" + failed)
    expected = await apsis.schedule(ora.now() + 3600, Instance("b", {}), expected=True)
    # the newest run of b is a later succeeded one
    later = await apsis.rerun(runs["b"])
    await apsis.skip(later)
    await apsis.mark(later, State.success)

    async def change() -> None:
        """Starts the expected run of b once the tree is built."""
        # the batch yields after creating its run of a
        await _first_message(apsis, "a")
        await apsis.start(expected)

    _, batch = await asyncio.gather(change(), _create(apsis, runs["a"], "everything"))

    new = {apsis.run_store.get(r)[1].inst.job_id: r for r in batch.run_ids}
    assert list(new) == list(rerun)
    assert batch.changed == [Instance(j, {}) for j in left]
    if "d" in new:
        conds = apsis.run_store.get(new["d"])[1].conds
        assert conds == [PinnedDependency("e", {}, run_id=new["e"]), Dependency("b")]
    await apsis.shut_down()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "added, rerun, left",
    [
        # d now needs e too, so e goes first
        ({"d": "e"}, "aed", ""),
        # d and e now need each other
        ({"d": "e", "e": "d"}, "a", "de"),
    ],
)
async def test_dependency_added_since_the_old_runs(
    tmp_path: Path, added: dict[str, str], rerun: str, left: str
) -> None:
    apsis, runs = await _make_succeeded(tmp_path, {"d": "a", "e": "a"})
    for job_id, upstream in added.items():
        job = apsis.jobs.get_job(job_id)
        job.conds = (*job.conds, Dependency(upstream))

    batch = await _create(apsis, runs["a"], "everything")

    new = {apsis.run_store.get(r)[1].inst.job_id: r for r in batch.run_ids}
    assert list(new) == list(rerun)
    assert batch.changed == [Instance(j, {}) for j in left]
    if "d" in new:
        conds = apsis.run_store.get(new["d"])[1].conds
        assert conds == [PinnedDependency(j, {}, run_id=new[j]) for j in "ae"]
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_created_instance_whose_expected_run_starts(tmp_path: Path) -> None:
    apsis, runs = await _make_succeeded(tmp_path, {"b": "a", "c": "b", "d": "a"})
    expected = await apsis.schedule(ora.now() + 3600, Instance("b", {}), expected=True)

    async def change() -> None:
        """Starts the expected run of b and leaves d to be left alone."""
        # the batch yields after creating its run of b
        await _first_message(apsis, "b")
        await apsis.start(expected)
        await _leave_unfinished(apsis, runs["d"])

    _, batch = await asyncio.gather(change(), _create(apsis, runs["a"], "everything"))

    assert [apsis.run_store.get(r)[1].inst.job_id for r in batch.run_ids] == ["a", "b", "c"]
    assert batch.changed == [Instance("d", {})]
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_unfinished_run_older_than_the_lookback_refuses(tmp_path: Path) -> None:
    apsis, _, (a, _, _) = await _make_apsis(tmp_path, lookback=0.01)
    older = await apsis.rerun(a, time=ora.now() + 3600)
    await asyncio.sleep(0.02)

    with pytest.raises(RunError, match=f"has a run in flight, {older.run_id}$"):
        await apsis.rerun_batch(a, "not-succeeded")
    await apsis.shut_down()


@pytest.mark.asyncio
@pytest.mark.parametrize("ask_new", [False, True])
async def test_run_left_new_does_not_refuse(tmp_path: Path, ask_new: bool) -> None:
    apsis, _, (a, _, _) = await _make_apsis(tmp_path)
    # as a hard kill part way through scheduling leaves it
    new = Run(Instance("a", {}))
    apsis.run_store.add(new)

    batch = await _create(apsis, new if ask_new else a, "not-succeeded")

    assert len(batch.run_ids) == 3
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_one_batch_of_an_instance_at_a_time(tmp_path: Path) -> None:
    apsis, _, (a, _, _) = await _make_apsis(tmp_path)
    refused = r"^a\(\) is already being rerun$"
    first = asyncio.ensure_future(_create(apsis, a, "not-succeeded"))
    # the first has started its tree build
    await asyncio.sleep(0)

    with pytest.raises(RunError, match=refused):
        await apsis.rerun_batch(a, "not-succeeded")
    # the first is creating its runs, so the refusal can name its batch
    await _first_message(apsis, "a")
    with pytest.raises(RunError, match=r"^a\(\) is already being rerun in rerun batch b\d+$"):
        await apsis.rerun_batch(a, "not-succeeded")

    batch = await first
    assert _job_runs(apsis, "a") == {a.run_id, batch.run_ids[0]}
    # the in flight rule judges it now, and its refusal frees the instance too
    for _ in range(2):
        with pytest.raises(RunError, match=f"in rerun batch {batch.batch_id}$"):
            await apsis.rerun_batch(a, "not-succeeded")
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_refusal_names_the_batch_of_a_run_scheduled_for_later(tmp_path: Path) -> None:
    apsis, _, (a, _, _) = await _make_apsis(tmp_path)
    # like a pending retry of a batch run, which is only in the db
    await apsis.rerun(a, time=ora.now() + 3600, meta={"rerun_batch": {"id": "b7"}})

    with pytest.raises(RunError, match="in rerun batch b7$"):
        await apsis.rerun_batch(a, "not-succeeded")
    await apsis.shut_down()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "step, error",
    [
        ("apsis.get_tree", OSError),
        # the caller is cancelled while it waits
        ("apsis.get_tree", asyncio.CancelledError),
        ("Apsis.rerun", OSError),
    ],
)
async def test_failure_frees_the_instance(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, step: str, error: type[BaseException]
) -> None:
    apsis, _, (a, _, _) = await _make_apsis(tmp_path)

    async def fail(*_: object, **__: object) -> None:
        raise error

    with monkeypatch.context() as patch:
        patch.setattr(f"apsis.apsis.{step.removeprefix('apsis.')}", fail)
        with pytest.raises(error):
            await apsis.rerun_batch(a, "not-succeeded")

    assert len((await _create(apsis, a, "not-succeeded")).run_ids) == 3
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_instance_with_an_expected_run(tmp_path: Path) -> None:
    apsis, _, (a, b, _) = await _make_apsis(tmp_path)
    await apsis.schedule(ora.now() + 3600, Instance("b", {}), expected=True)

    batch = await _create(apsis, a, "not-succeeded")

    new_a, new_b, _ = batch.run_ids
    assert batch.changed == []
    conds = apsis.run_store.get(new_b)[1].conds
    assert conds == [PinnedDependency("a", {}, run_id=new_a)]
    assert f"scheduled as rerun of {b.run_id}" in run_log(apsis, new_b)
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_run_summaries_of_batch(tmp_path: Path) -> None:
    apsis, _, (a, _, _) = await _make_apsis(tmp_path)

    with apsis.summary_publisher.subscription() as sub:
        batch = await _create(apsis, a, "not-succeeded", user="alice")
        # a browser keeps the last summary it gets of each run
        sent = {m["run_summary"]["run_id"]: m["run_summary"] for m in sub.drain()}

    ids = {"id": batch.batch_id}
    header = ids | {"user": "alice", "run_id": a.run_id, "choice": "not-succeeded"}
    header |= {"job_id": "a", "args": {}, "planned": 3}
    new_a, new_b, _ = batch.run_ids
    first, *rest = (sent[r]["rerun_batch"] for r in batch.run_ids)
    # only a read of the batch has the instances left alone
    assert first == header | {"time": first["time"]}
    assert apsis.get_batch(batch.batch_id)["changed"] == []
    assert rest == [ids | {"pinned": [new_a]}, ids | {"pinned": [new_b]}]
    assert [r["pinned"] for r in apsis.get_batch(batch.batch_id)["runs"]] == [[], [new_a], [new_b]]
    # a browser that connects later gets the stored summaries
    summaries = apsis.run_store.get_summaries([a.run_id, *batch.run_ids])
    old, *new = (ujson.loads(s)["run_summary"] for s in summaries)
    assert "rerun_batch" not in old
    assert [r["rerun_batch"] for r in new] == [first, *rest]
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_start_run_only_gets_a_log_line(tmp_path: Path) -> None:
    apsis, db, (a, _, _) = await _make_apsis(tmp_path)

    def stored() -> tuple:
        run = db.run_db.get(a.run_id)
        return run.state, run.timestamp, run.times, run.meta

    before, log = stored(), run_log(apsis, a.run_id)

    batch = await _create(apsis, a, "not-succeeded", user="alice")

    assert stored() == before
    assert run_log(apsis, a.run_id) == [*log, f"started rerun batch {batch.batch_id} by alice"]
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_root_that_depends_on_itself(tmp_path: Path) -> None:
    apsis, db, _ = await _make_apsis(tmp_path)
    dep = {"type": "dependency", "job_id": "loop"}
    # jso_to_job empties the program dict
    jobs = [
        jso_to_job({"program": dict(NO_OP), "condition": [dict(dep)]}, j) for j in ("loop", "under")
    ]
    apsis.jobs = Jobs(InMemoryJobs(jobs), db.job_db)
    loop, under = [await apsis.schedule(None, Instance(j.job_id, {})) for j in jobs]
    for run in (loop, under):
        await apsis.skip(run)

    batch = await _create(apsis, loop, "not-succeeded")

    new_loop, new_under = (apsis.run_store.get(r)[1] for r in batch.run_ids)
    assert (new_loop.inst, new_under.inst) == (loop.inst, under.inst)
    assert new_under.conds == [PinnedDependency("loop", {}, run_id=new_loop.run_id)]
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_runs_of_stopped_creation(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    apsis, db, (a, b, c) = await _make_apsis(tmp_path)
    held, _ = _hold_creation(monkeypatch, apsis, "c")

    batch = await apsis.rerun_batch(a, "not-succeeded", user="alice")
    await held.wait()
    new_a, new_b = batch.run_ids
    # already saved part way through, as a hard stop would leave it
    header, saved = (db.run_db.get(r).meta["rerun_batch"] for r in (new_a, new_b))
    await apsis.shut_down()

    assert _job_runs(apsis, "c") == {c.run_id}
    assert f"rerun batch b{new_a[1:]} stopped part way, without c()" in run_log(apsis, new_a)
    # the stopped creation freed the instance, so the in flight rule judges it
    with pytest.raises(RunError, match=f"in rerun batch b{new_a[1:]}$"):
        await apsis.rerun_batch(a, "not-succeeded")
    assert header | {"time": None} == {
        "id": f"b{new_a[1:]}",
        "user": "alice",
        "time": None,
        "run_id": a.run_id,
        "job_id": "a",
        "args": {},
        "choice": "not-succeeded",
        "planned": 3,
    }
    assert saved == {"id": f"b{new_a[1:]}", "pinned": [new_a]}
    restarted = Apsis(apsis.cfg, _chain(), SqliteDB.open(tmp_path / "apsis.db"))
    read = restarted.get_batch(f"b{new_a[1:]}")
    assert [r["run_id"] for r in read["runs"]] == [new_a, new_b]
    assert (read["creating"], read["interrupted"], "changed" in read) == (False, True, False)


@pytest.mark.asyncio
async def test_cancelled_caller_gets_the_whole_batch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    apsis, _, olds = await _make_apsis(tmp_path)
    held, release = _hold_creation(monkeypatch, apsis, "a")

    task = asyncio.ensure_future(apsis.rerun_batch(olds[0], "not-succeeded"))
    await held.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    with pytest.raises(RunError, match="is already being rerun$"):
        await apsis.rerun_batch(olds[0], "not-succeeded")
    last = asyncio.ensure_future(_first_message(apsis, "c"))
    release.set()
    await asyncio.wait_for(last, 5)

    new_ids = []
    for job_id, old in zip("abc", olds, strict=True):
        (new_id,) = _job_runs(apsis, job_id) - {old.run_id}
        new_ids.append(new_id)
    assert _batch_run_ids(apsis, f"b{new_ids[0][1:]}") == new_ids
    assert run_log(apsis, olds[0].run_id).count(f"started rerun batch b{new_ids[0][1:]}") == 1
    # skipping the waiting runs leaves nothing running
    for run in apsis.run_store.query(state=State.waiting)[1]:
        await apsis.skip(run)
    assert asyncio.all_tasks() == {asyncio.current_task()}


@pytest.mark.asyncio
async def test_answers_once_the_batch_has_its_id(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    apsis, _, (a, _, _) = await _make_apsis(tmp_path)
    _, release = _hold_creation(monkeypatch, apsis, "c")
    body = {"downstream": "not-succeeded"}
    request = SimpleNamespace(
        app=SimpleNamespace(apsis=apsis), ctx=SimpleNamespace(user=None), body=b"{}", json=body
    )

    reply = ujson.loads((await api.run_rerun(request, a.run_id)).body)

    batch_id = reply["rerun_batch"]["id"]
    assert reply["rerun_batch"] == {"id": batch_id, "planned": 3, "creating": True}
    assert list(reply["runs"]) == [reply["show_run_id"]]
    read = apsis.get_batch(batch_id)
    assert (read["creating"], read["planned"], len(read["runs"])) == (True, 3, 2)
    assert not {"changed", "interrupted"} & read.keys()
    (row,) = apsis.get_batches(None, 1)["batches"]
    assert (row["creating"], row["planned"]) == (True, 3)

    release.set()
    await _created(apsis, Batch(batch_id))
    read = apsis.get_batch(batch_id)
    assert (read["creating"], read["changed"], read["counts"]) == (False, [], {"waiting": 3})
    assert "interrupted" not in read
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_cancel_refused_while_creating(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    apsis, _, (a, _, _) = await _make_apsis(tmp_path)
    _, release = _hold_creation(monkeypatch, apsis, "c")
    batch = await apsis.rerun_batch(a, "not-succeeded")

    with pytest.raises(RunError, match=f"^rerun batch {batch.batch_id} is still being created$"):
        await apsis.cancel_batch(batch.batch_id)

    assert apsis.get_batch(batch.batch_id)["counts"] == {"waiting": 2}
    release.set()
    await _created(apsis, batch)
    assert await apsis.cancel_batch(batch.batch_id) == batch.run_ids[::-1]
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_creation_that_fails_part_way(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    apsis, _, (a, _, _) = await _make_apsis(tmp_path)
    rerun = apsis.rerun

    async def fail(run: Run, **kw_args: Any) -> Run:
        if run.inst.job_id == "c":
            raise OSError("disk full")
        return await rerun(run, **kw_args)

    monkeypatch.setattr(apsis, "rerun", fail)

    batch = await _create(apsis, a, "not-succeeded")

    read = apsis.get_batch(batch.batch_id)
    assert (read["interrupted"], read["planned"], len(read["runs"])) == (True, 3, 2)
    assert "changed" not in read
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_read_runs_changed_since(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    apsis, _, (a, _, _) = await _make_apsis(tmp_path)
    batch = await _create(apsis, a, "not-succeeded")
    new_c = batch.run_ids[-1]
    # the first read and the skip happen in the same instant
    instant = ora.now()
    monkeypatch.setattr("apsis.apsis.now", lambda: instant)

    async def read(**query: str) -> tuple[int, dict]:
        args = RequestParameters({k: [v] for k, v in query.items()})
        request = SimpleNamespace(args=args, app=SimpleNamespace(apsis=apsis))
        response = await api.rerun_batch(request, batch.batch_id)
        return response.status, ujson.loads(response.body)

    _, first = await read()
    _, unchanged = await read(since=first["as_of"])
    await apsis.skip(apsis.run_store.get(new_c)[1])
    _, later = await read(since=first["as_of"])

    assert [r["run_id"] for r in first["runs"]] == batch.run_ids
    assert unchanged["runs"] == []
    assert [r["run_id"] for r in later["runs"]] == [new_c]
    assert later["counts"] == {"waiting": 2, "skipped": 1}
    assert (await read(since="yesterday"))[0] == 400
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_tree_root_names_the_batch_it_waits_in(tmp_path: Path) -> None:
    apsis, _, (a, _, _) = await _make_apsis(tmp_path)

    async def root_batch() -> str | None:
        return (await apsis.get_downstream_tree(a)).to_jso()["root"]["rerun_batch"]

    batch = await _create(apsis, a, "not-succeeded")
    assert await root_batch() == batch.batch_id
    # a finished run names no batch
    await apsis.skip(apsis.run_store.get(batch.run_ids[0])[1])
    assert await root_batch() is None
    # nor does an unfinished run outside a batch
    await apsis.rerun(a)
    assert await root_batch() is None
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_batch_waits_for_a_tree_build(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    apsis, _, (a, b, c) = await _make_apsis(tmp_path)
    release = asyncio.Event()

    async def build(*args: Any) -> Tree:
        # builds for other runs than a hold their turn until released
        if args[-1] is not a:
            await release.wait()
        return await get_tree(*args)

    monkeypatch.setattr("apsis.apsis.get_tree", build)
    held = [asyncio.ensure_future(apsis.get_downstream_tree(r)) for r in (b, c)]
    task = asyncio.ensure_future(_create(apsis, a, "not-succeeded"))
    await asyncio.sleep(0.1)
    assert _job_runs(apsis, "a") == {a.run_id}

    release.set()
    assert len((await task).run_ids) == 3
    await asyncio.gather(*held)
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_run_that_fails_to_bind_joins_batch(tmp_path: Path) -> None:
    apsis, db, (a, _, _) = await _make_apsis(tmp_path)
    program = {"type": "procstar-shell", "command": "{{ nope }}", "group_id": "default"}
    apsis.jobs = Jobs(_chain(program), db.job_db)

    batch = await _create(apsis, a, "not-succeeded")

    _, new_b, new_c = (apsis.run_store.get(r)[1] for r in batch.run_ids)
    assert new_b.state == State.error
    assert new_b.meta["rerun_batch"] == {"id": batch.batch_id}
    assert new_c.conds == [PinnedDependency("b", {}, run_id=new_b.run_id)]
    # b errored before c's wait started, so c is skipped within a few loop steps
    for _ in range(10):
        await asyncio.sleep(0)
    assert new_c.state == State.skipped
    assert new_c.meta["state_reason"] == f"upstream run {new_b.run_id} of b() is error"
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_saving_the_header_wakes_no_waiter(tmp_path: Path) -> None:
    apsis, _, (a, _, _) = await _make_apsis(tmp_path)

    with apsis.run_store.publisher.subscription(a.inst) as sub:
        await _create(apsis, a, "not-succeeded", include=set())
        states = [m.state for m in sub.drain()]

    # saving the header or what was left alone would repeat it
    assert states.count(State.waiting) == 1
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_pinned_run_not_found(tmp_path: Path) -> None:
    apsis, _, _ = await _make_apsis(tmp_path)
    cond = PinnedDependency("a", {}, run_id="r999")

    result = await cond.wait(apsis.run_store)

    assert result == cond.Transition(State.error, "no run r999 of a()")
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_pinned_unfinished_state_passed(tmp_path: Path) -> None:
    apsis, _, _ = await _make_apsis(tmp_path)
    a = await apsis.schedule(None, Instance("a", {}))
    cond = PinnedDependency("a", {}, run_id=a.run_id, states=State.running)
    wait = asyncio.ensure_future(cond.wait(apsis.run_store))
    # the wait reads the run and blocks
    await asyncio.sleep(0)

    for state in (State.starting, State.running, State.success):
        apsis._transition(a, state)

    assert await wait is True
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_cancelled_caller_of_cancel(tmp_path: Path) -> None:
    apsis, _, (a, _, _) = await _make_apsis(tmp_path)
    batch = await _create(apsis, a, "not-succeeded")

    task = asyncio.ensure_future(apsis.cancel_batch(batch.batch_id))
    # the newest run is skipped first and the first run last
    await _first_message(apsis, "c")
    last = asyncio.ensure_future(_first_message(apsis, "a"))
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    await asyncio.wait_for(last, 5)

    assert apsis.get_batch(batch.batch_id)["counts"] == {"skipped": 3}
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_cancel_run_that_stops_waiting(tmp_path: Path) -> None:
    apsis, _, (a, b, _) = await _make_apsis(tmp_path)
    batch = await _create(apsis, a, "not-succeeded")
    new_a, new_b, new_c = batch.run_ids
    _, run = apsis.run_store.get(new_c)
    newest = await _add_later(apsis, batch.batch_id, b)

    async def skip() -> None:
        """Skips the run the cancel is about to skip."""
        # the cancel skips the newest run first and new_c next
        await _first_message(apsis, "b")
        await apsis.skip(run, user="bob")

    # the other skip takes the run while the cancel is still stopping its wait
    _, run_ids = await asyncio.gather(skip(), apsis.cancel_batch(batch.batch_id, user="alice"))

    assert run_ids == [newest.run_id, new_b, new_a]
    log = run_log(apsis, new_c)
    assert "skipped by bob" in log
    assert f"cancelled rerun batch {batch.batch_id} by alice" not in log
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_cancel_run_that_joins(tmp_path: Path) -> None:
    apsis, _, (a, b, _) = await _make_apsis(tmp_path)
    batch = await _create(apsis, a, "not-succeeded")

    async def add_run() -> str:
        """Adds a scheduled run to the batch part way through the cancel, as a retry would."""
        await _first_message(apsis, "c")
        return (await _add_later(apsis, batch.batch_id, b)).run_id

    later, run_ids = await asyncio.gather(add_run(), apsis.cancel_batch(batch.batch_id))

    assert later in run_ids
    assert apsis.run_store.get(later)[1].state == State.skipped
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_cancel_batch_with_a_pending_retry(tmp_path: Path) -> None:
    apsis, db, (a, _, _) = await _make_apsis(tmp_path)
    failing = {"type": "no-op", "success": False}
    jobs = [
        jso_to_job({"program": program, "condition": [cond]}, job_id)
        for job_id, program, cond in (
            ("a", dict(NO_OP), {"type": "const", "value": False}),
            ("b", failing, {"type": "dependency", "job_id": "a"}),
            ("c", dict(NO_OP), {"type": "dependency", "job_id": "b"}),
            ("d", dict(NO_OP), {"type": "dependency", "job_id": "c"}),
        )
    ]
    jobs[1].retry = Retry(1, 300)
    apsis.jobs = Jobs(InMemoryJobs(jobs), db.job_db)
    await apsis.skip(await apsis.schedule(None, Instance("d", {})))
    batch = await _create(apsis, a, "not-succeeded")
    new_a, new_b, new_c, new_d = batch.run_ids
    # b fails once a runs, and its retry joins the batch
    with apsis.run_store.publisher.subscription(Instance("b", {})) as sub:
        await apsis.start(apsis.run_store.get(new_a)[1])
        await _next_scheduled(sub)
    retry = apsis.get_batch(batch.batch_id)["runs"][-1]
    assert (retry["job_id"], retry["pinned"]) == ("b", [new_a])

    run_ids = await apsis.cancel_batch(batch.batch_id, user="alice")

    assert run_ids == [new_d, new_c, retry["run_id"]]
    for run_id in run_ids:
        assert f"cancelled rerun batch {batch.batch_id} by alice" in run_log(apsis, run_id)
    await apsis.shut_down()


@pytest.mark.asyncio
@pytest.mark.parametrize("expected", [False, True])
@pytest.mark.parametrize("operation, then", [("skip", State.skipped), ("start", State.waiting)])
@pytest.mark.parametrize("table", ["runs", "run_summary"])
async def test_skip_or_start_whose_write_fails(
    tmp_path: Path, table: str, operation: str, then: State, expected: bool
) -> None:
    apsis, db, _ = await _make_apsis(tmp_path)
    later = await apsis.schedule(ora.now() + 3600, Instance("a", {}), expected=expected)
    run = apsis.run_store.get(later.run_id)[1]

    def fields() -> tuple:
        return run.state, run.expected, run.timestamp, dict(run.times), dict(run.meta)

    def stored() -> list[list[tuple]]:
        query = "SELECT * FROM {} WHERE run_id = ?"
        tables = ("runs", "run_summary")
        return [list(db.conn.execute(query.format(t), (run.run_id,))) for t in tables]

    def alter(*statements: str) -> None:
        conn = db.conn
        for statement in statements:
            conn.execute(statement)
        conn.commit()

    before, rows = fields(), stored()
    events = ("INSERT", "UPDATE")
    fail = "BEGIN SELECT RAISE(ABORT, 'disk full'); END"
    alter(*(f"CREATE TRIGGER fail_{e} BEFORE {e} ON {table} {fail}" for e in events))
    with pytest.raises(sqlite3.IntegrityError, match="disk full"):
        await getattr(apsis, operation)(run)
    alter(*(f"DROP TRIGGER fail_{e}" for e in events))

    # neither the run nor its summary was saved
    assert stored() == rows
    assert fields() == before
    assert [(r, r.state) for r in apsis.scheduled.get_runs()] == [(later, State.scheduled)]
    await getattr(apsis, operation)(apsis.run_store.get(later.run_id)[1])
    assert db.run_db.get(later.run_id).state == then
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_skip_that_fails_after_its_write(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    apsis, db, _ = await _make_apsis(tmp_path)
    later = await apsis.schedule(ora.now() + 3600, Instance("a", {}), expected=True)

    def fail(*_: object) -> None:
        raise OSError("disk full")

    # publishing comes after the write
    monkeypatch.setattr(apsis.summary_publisher, "publish", fail)
    with pytest.raises(OSError):
        await apsis.skip(later)

    assert db.run_db.get(later.run_id).state == later.state == State.skipped
    assert apsis.scheduled.get_runs() == []
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_time_limit_counts_from_the_pinned_waits(tmp_path: Path) -> None:
    apsis, db, _ = await _make_apsis(tmp_path)
    upstream = {"type": "dependency", "job_id": "a"}
    ready, never = ({"type": "const", "value": v} for v in (True, False))
    conds = {"a": [], "b": [upstream], "c": [ready, never, upstream]}
    # loading a job empties its dicts
    jobs = [
        jso_to_job({"program": dict(NO_OP), "condition": [dict(d) for d in c]}, j)
        for j, c in conds.items()
    ]
    apsis.jobs = Jobs(InMemoryJobs(jobs), db.job_db)
    limit = 0.2
    apsis.cfg["waiting"] = {"max_time": limit}
    a = await apsis.schedule(ora.now() + 3600, Instance("a", {}))
    pins = {a.inst: a.run_id}
    b, c = [await apsis.schedule(None, Instance(j, {}), pins=pins) for j in "bc"]
    assert c.conds == [
        PinnedDependency("a", {}, run_id=a.run_id),
        ConstantCondition(True),
        ConstantCondition(False),
    ]

    # longer than the limit
    await asyncio.sleep(2 * limit)
    assert b.state == c.state == State.waiting
    await apsis.start(a)

    assert await finished(apsis, b.run_id) == State.success
    assert await finished(apsis, c.run_id) == State.error
    assert c.times["error"] - a.times["success"] >= 0.9 * limit
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_cancel_run_that_starts_after_being_read(tmp_path: Path) -> None:
    apsis, _, (a, b, _) = await _make_apsis(tmp_path)
    batch = await _create(apsis, a, "not-succeeded")
    later, newest = [await _add_later(apsis, batch.batch_id, b) for _ in range(2)]

    async def start() -> None:
        """Starts a run after the cancel has read it and before it skips it."""
        # the cancel reads every run and then skips the newest first
        await _first_message(apsis, "b")
        await apsis.start(later)

    _, run_ids = await asyncio.gather(start(), apsis.cancel_batch(batch.batch_id))

    assert run_ids == [newest.run_id, later.run_id, *batch.run_ids[::-1]]
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_batch_with_an_archived_run(tmp_path: Path) -> None:
    apsis, db, (a, b, _) = await _make_apsis(tmp_path)
    # a batch of one run has no pins
    batch = await _create(apsis, a, "not-succeeded", include=set())
    later, gone = [await _add_later(apsis, batch.batch_id, b) for _ in range(2)]
    await apsis.skip(gone)
    db.archive(tmp_path / "archive.db", [gone.run_id])
    listed = [*batch.run_ids, later.run_id, gone.run_id]

    read = apsis.get_batch(batch.batch_id)

    assert [(r["run_id"], r["pinned"]) for r in read["runs"]] == [(r, []) for r in listed]
    assert read["counts"] == {"waiting": 1, "scheduled": 1, "skipped": 1}
    (row,) = apsis.get_batches("b999999999999999999", 1)["batches"]
    assert row["counts"] == read["counts"]
    assert await apsis.cancel_batch(batch.batch_id) == [later.run_id, *batch.run_ids]
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_batch_in_the_old_shape(tmp_path: Path) -> None:
    apsis, _, (a, b, _) = await _make_apsis(tmp_path)
    first = await apsis.rerun(a, time=ora.now() + 3600)
    batch_id = f"b{first.run_id[1:]}"
    second = await _add_later(apsis, batch_id, b)
    run_ids = [first.run_id, second.run_id]
    # the first run listed the runs and their waits, and is stored again as it changes
    first.meta["rerun_batch"] = {
        "id": batch_id,
        "user": "alice",
        "time": str(ora.now()),
        "run_id": a.run_id,
        "choice": "not-succeeded",
        "run_ids": run_ids,
        "pinned": {second.run_id: [first.run_id]},
    }
    apsis.run_store.update(first, ora.now())

    read = apsis.get_batch(batch_id)

    assert [(r["run_id"], r["pinned"]) for r in read["runs"]] == [(r, []) for r in run_ids]
    # its header predates planned and changed, so it says nothing about how creation ended
    assert not {"planned", "changed", "interrupted"} & read.keys()
    (row,) = apsis.get_batches("b999999999999999999", 1)["batches"]
    assert row["counts"] == {"scheduled": 2}
    assert await apsis.cancel_batch(batch_id) == run_ids[::-1]
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_batch_with_an_unreadable_run(tmp_path: Path) -> None:
    apsis, db, (a, _, _) = await _make_apsis(tmp_path)
    batch = await _create(apsis, a, "not-succeeded")
    new_a, new_b, new_c = batch.run_ids
    await apsis.skip(apsis.run_store.get(new_c)[1])
    _make_unreadable(db, new_c)

    assert await apsis.cancel_batch(batch.batch_id) == [new_b, new_a]

    _make_unreadable(db, new_a)
    assert apsis.get_batches("b999999999999999999", 1) == {"batches": [], "more": False}
    refused = f"^can't read rerun batch {batch.batch_id}: "
    with pytest.raises(RunError, match=refused):
        apsis.get_batch(batch.batch_id)
    with pytest.raises(RunError, match=refused):
        await apsis.cancel_batch(batch.batch_id)
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_get_batches(tmp_path: Path) -> None:
    apsis, db, (a, b, c) = await _make_apsis(tmp_path, lookback=86400)
    first = await _create(apsis, a, "not-succeeded", user="alice")
    await apsis.cancel_batch(first.batch_id)
    second = await _create(apsis, b, "not-succeeded")
    await apsis.skip(apsis.run_store.get(second.run_ids[1])[1])
    third = await _create(apsis, c, "not-succeeded")
    # the oldest batch is outside the lookback and the middle one changed last
    for batch, age in ((first, 90000), (second, 0)):
        _, run = apsis.run_store.get(batch.run_ids[0])
        run.timestamp = ora.now() - age
        apsis.run_store.update(run, run.timestamp)

    page = apsis.get_batches(None, 2)
    older = apsis.get_batches(page["batches"][-1]["id"], 1)

    assert [(x["id"], x["counts"]) for x in page["batches"]] == [
        (third.batch_id, {"waiting": 1}),
        (second.batch_id, {"skipped": 1, "waiting": 1}),
    ]
    assert page["more"]
    header = apsis.run_store.get(first.run_ids[0])[1].meta["rerun_batch"]
    fields = ("id", "user", "time", "run_id", "job_id", "args", "choice", "planned")
    row = {k: header[k] for k in fields} | {"creating": False, "counts": {"skipped": 3}}
    assert older == {"batches": [row], "more": False}
    with pytest.raises(ValueError, match="invalid before: b01"):
        apsis.get_batches("b01", 1)
    await apsis.shut_down()


@pytest.mark.parametrize(
    "query, limit",
    [
        ({"before": "b9"}, 50),
        ({"before": "b9", "limit": "1000"}, 200),
        ({}, 50),
        ({"before": "b9", "limit": "0"}, None),
        ({"before": "b9", "limit": "ten"}, None),
    ],
)
@pytest.mark.asyncio
async def test_rerun_batches_query(query: dict[str, str], limit: int | None) -> None:
    asked = []

    def get_batches(before: str | None, limit: int) -> dict:
        asked.append((before, limit))
        return {}

    args = RequestParameters({k: [v] for k, v in query.items()})
    app = SimpleNamespace(apsis=SimpleNamespace(get_batches=get_batches))

    response = await api.rerun_batches(SimpleNamespace(args=args, app=app))

    assert response.status == (400 if limit is None else 200)
    assert asked == ([] if limit is None else [(query.get("before"), limit)])


def test_print_batch_tree() -> None:
    con = rich.console.Console(theme=THEME, force_terminal=False)
    time = "2026-01-01T12:00:00Z"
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
    batch = {
        "id": "b4",
        "user": "alice",
        "time": time,
        "run_id": "r1",
        "choice": "not-succeeded",
        "runs": runs,
        "counts": {"success": 4},
    }

    with con.capture() as capture:
        print_batch_tree(batch, con)

    assert capture.get().splitlines() == [
        f"rerun batch b4: failed dependents of r1, by alice at {format_time(time)}",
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
        (
            {"changed": [{"job_id": "b", "args": {}}]},
            "1 dependent was left alone since it changed, b",
        ),
    ],
)
def test_print_batch_status(state: dict, line: str) -> None:
    con = rich.console.Console(theme=THEME, force_terminal=False)
    run = {"run_id": "r4", "job_id": "a", "args": {}, "state": "waiting", "pinned": []}
    # a retry is a second run of the instance
    runs = [run, run | {"run_id": "r5"}]
    batch = {"id": "b4", "user": None, "time": "2026-01-01T12:00:00Z", "run_id": "r1"}
    batch |= {"choice": "everything", "planned": 3, "runs": runs, "counts": {"waiting": 2}}

    with con.capture() as capture:
        print_batch_tree(batch | state, con)

    assert capture.get().splitlines()[2] == line
