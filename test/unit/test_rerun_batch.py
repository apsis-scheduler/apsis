"""
Tests creating a rerun batch while other things happen.
"""

import asyncio
from pathlib import Path
from typing import Any

import ora
import pytest
import rich.console
import ujson

from apsis.apsis import Apsis
from apsis.cmdline import THEME, format_time, print_batch_tree, print_rerun_batch
from apsis.cond.dependency import Dependency, PinnedDependency
from apsis.config import check
from apsis.downstream import Tree, get_tree
from apsis.jobs import InMemoryJobs, Jobs, Retry, jso_to_job
from apsis.runs import Instance, Run, RunError
from apsis.sqlite import SqliteDB
from apsis.states import State
from test.unit.test_refresh import run_log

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


async def _make_apsis(tmp_path: Path) -> tuple[Apsis, SqliteDB, list[Run]]:
    """Returns an apsis with skipped runs of a, b and c."""
    db_path = tmp_path / "apsis.db"
    SqliteDB.create(db_path)
    db = SqliteDB.open(db_path)
    cfg = check({"job_dir": str(tmp_path), "database": str(db_path)}, tmp_path)
    apsis = Apsis(cfg, _chain(), db)
    runs = [await apsis.schedule(None, Instance(j, {})) for j in "abc"]
    for run in runs:
        await apsis.skip(run)
    return apsis, db, runs


def _job_runs(apsis: Apsis, job_id: str) -> set[str]:
    return {r.run_id for r in apsis.run_store.query(job_id=job_id)[1]}


async def _first_message(apsis: Apsis, job_id: str) -> None:
    """Returns at the first event loop step after a run of `job_id` changes."""
    with apsis.run_store.publisher.subscription(predicate=lambda m: m.job_id == job_id) as sub:
        await anext(sub)


async def _loop_steps(count: int) -> None:
    """Returns after `count` event loop steps."""
    for _ in range(count):
        await asyncio.sleep(0)


@pytest.mark.asyncio
@pytest.mark.parametrize("change", ["rerun", "finished", "archived", "expected finished"])
async def test_instance_changed_while_creating(tmp_path: Path, change: str) -> None:
    apsis, db, (a, b, _) = await _make_apsis(tmp_path)
    if change == "expected finished":
        ahead = await apsis.schedule(ora.now() + 3600, Instance("b", {}), expected=True)

    async def change_b() -> set[str]:
        """Changes the runs of b and returns the ones there should be."""
        # the batch yields after creating its run of a
        await _first_message(apsis, "a")
        if change == "archived":
            db.archive(tmp_path / "archive.db", [b.run_id])
            return set()
        if change == "expected finished":
            await apsis.skip(ahead)
            return {b.run_id, ahead.run_id}
        other = await apsis.rerun(b, time=ora.now() + 3600)
        if change == "finished":
            await apsis.skip(other)
        return {b.run_id, other.run_id}

    b_runs, batch = await asyncio.gather(change_b(), apsis.rerun_batch(a, "not-succeeded"))

    new_a, new_c = batch.run_ids
    assert batch.changed == [Instance("b", {})]
    assert _job_runs(apsis, "b") == b_runs
    assert apsis.run_store.get(new_c)[1].conds == [Dependency("b")]
    assert "not rerunning b(), it can't be rerun now" in run_log(apsis, new_a)
    not_pinned = "dependency on b() not pinned, it has no new run before this one"
    assert not_pinned in run_log(apsis, new_c)
    await apsis.shut_down()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "change, rerun", [("pending retry", False), ("only expected", False), ("expected", True)]
)
async def test_newest_run_after_the_tree_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, change: str, rerun: bool
) -> None:
    apsis, db, (a, b, _) = await _make_apsis(tmp_path)
    apsis.jobs = Jobs(_chain({"type": "no-op", "success": False}), db.job_db)
    apsis.jobs.get_job("b").retry = Retry(1, 300)

    async def build(*args: Any) -> Tree:
        """Builds the tree, then changes b before the batch gets to it."""
        tree = await get_tree(*args)
        if change == "pending retry":
            with apsis.run_store.publisher.subscription(
                predicate=lambda m: m.job_id == "b" and m.state == State.scheduled
            ) as sub:
                # starting a waiting run skips the wait
                await apsis.start(await apsis.schedule(None, Instance("b", {})))
                # the first is the run started and the second its retry
                await anext(sub)
                await anext(sub)
        else:
            await apsis.schedule(ora.now() + 3600, Instance("b", {}), expected=True)
        if change == "only expected":
            db.archive(tmp_path / "archive.db", [b.run_id])
        return tree

    monkeypatch.setattr("apsis.apsis.get_tree", build)
    batch = await apsis.rerun_batch(a, "not-succeeded")

    assert batch.changed == ([] if rerun else [Instance("b", {})])
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_instance_whose_newest_run_cannot_be_read(tmp_path: Path) -> None:
    apsis, db, (a, _, c) = await _make_apsis(tmp_path)
    # each use of db.conn rolls back what's pending
    conn = db.conn
    conn.execute("UPDATE runs SET program = ? WHERE run_id = ?", ('{"type": "gone"}', c.run_id))
    conn.commit()

    batch = await apsis.rerun_batch(a, "not-succeeded")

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

    batch = await apsis.rerun_batch(a, "not-succeeded", include={Instance(j, {}) for j in include})

    assert [apsis.run_store.get(r)[1].inst.job_id for r in batch.run_ids] == list(rerun)
    assert batch.changed == [Instance(j, {}) for j in left]
    log = run_log(apsis, batch.run_ids[0])
    assert all(f"not rerunning {j}(), it can't be rerun now" in log for j in left)
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_scheduled_run_of_the_scheduler_refuses_only_if_asked_about(tmp_path: Path) -> None:
    apsis, _, (a, _, _) = await _make_apsis(tmp_path)
    ahead = await apsis.schedule(ora.now() + 3600, Instance("a", {}), expected=True)

    with pytest.raises(RunError, match=f"has a run in flight, {ahead.run_id}$"):
        await apsis.rerun_batch(ahead, "not-succeeded")
    batch = await apsis.rerun_batch(a, "not-succeeded")

    assert len(batch.run_ids) == 3
    await apsis.shut_down()


@pytest.mark.asyncio
# the first hasn't created its run of b yet
@pytest.mark.parametrize("steps", [7, 12, 17])
async def test_batch_downstream_of_one_being_created_refuses(tmp_path: Path, steps: int) -> None:
    apsis, _, (a, b, _) = await _make_apsis(tmp_path)
    first = asyncio.ensure_future(apsis.rerun_batch(a, "not-succeeded"))
    await _loop_steps(steps)

    with pytest.raises(RunError) as refusal:
        await apsis.rerun_batch(b, "not-succeeded")

    batch = await first
    assert str(refusal.value) == f"b() is already being rerun in rerun batch {batch.batch_id}"
    assert len(batch.run_ids) == 3
    assert len(_job_runs(apsis, "b")) == 2
    await apsis.shut_down()


@pytest.mark.asyncio
@pytest.mark.parametrize("rerun_root", [True, False])
@pytest.mark.parametrize("steps", [4, 10, 16])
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
@pytest.mark.parametrize(
    "days, max_lookup_runs",
    [
        # the run asked about is ahead of the window the tree reads
        (30, 10),
        # it has too many runs to look up by args
        (-30, 1),
    ],
)
async def test_run_the_tree_misses_refuses(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, days: int, max_lookup_runs: int
) -> None:
    monkeypatch.setattr("apsis.downstream.MAX_LOOKUP_RUNS", max_lookup_runs)
    apsis, _, _ = await _make_apsis(tmp_path)
    start = await apsis.schedule(ora.now() + days * 86400, Instance("a", {}))
    await apsis.skip(start)
    batch = await apsis.rerun_batch(start, "not-succeeded")

    with pytest.raises(RunError, match=f"in rerun batch {batch.batch_id}$"):
        await apsis.rerun_batch(start, "not-succeeded")
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_unfinished_run_behind_a_finished_one_refuses(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    apsis, _, (a, _, _) = await _make_apsis(tmp_path)
    batch = await apsis.rerun_batch(a, "not-succeeded")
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

    batch = await apsis.rerun_batch(a, "not-succeeded", include={Instance(j, {}) for j in "bc"})

    assert [apsis.run_store.get(r)[1].inst.job_id for r in batch.run_ids] == ["a", "c"]
    assert batch.changed == [Instance("b", {})]
    assert _job_runs(apsis, "b") == {b.run_id, busy.run_id}
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_dependent_with_an_older_unfinished_run_is_left_alone(tmp_path: Path) -> None:
    apsis, _, (a, b, _) = await _make_apsis(tmp_path)
    first = await apsis.rerun_batch(b, "not-succeeded")
    # the newest run of b is now a finished one
    await apsis.skip(await apsis.rerun(b))

    batch = await apsis.rerun_batch(a, "not-succeeded")

    assert batch.changed == [Instance("b", {})]
    unfinished = apsis.run_store.query(job_id="b", state=State.waiting)[1]
    assert [r.run_id for r in unfinished] == first.run_ids[:1]
    await apsis.shut_down()


@pytest.mark.asyncio
@pytest.mark.parametrize("ask_new", [False, True])
async def test_run_left_new_does_not_refuse(tmp_path: Path, ask_new: bool) -> None:
    apsis, _, (a, _, _) = await _make_apsis(tmp_path)
    # as a hard kill part way through scheduling leaves it
    new = Run(Instance("a", {}))
    apsis.run_store.add(new)

    batch = await apsis.rerun_batch(new if ask_new else a, "not-succeeded")

    assert len(batch.run_ids) == 3
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_one_batch_of_an_instance_at_a_time(tmp_path: Path) -> None:
    apsis, _, (a, _, _) = await _make_apsis(tmp_path)
    refused = r"^a\(\) is already being rerun$"
    first = asyncio.ensure_future(apsis.rerun_batch(a, "not-succeeded"))
    # the first has started its tree build
    await asyncio.sleep(0)

    with pytest.raises(RunError, match=refused):
        await apsis.rerun_batch(a, "not-succeeded")
    # the first is creating its runs
    await _first_message(apsis, "a")
    with pytest.raises(RunError, match=refused):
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
async def test_failed_tree_build_frees_the_instance(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    apsis, _, (a, _, _) = await _make_apsis(tmp_path)

    async def build(*_: object) -> Tree:
        raise OSError("disk full")

    with monkeypatch.context() as patch:
        patch.setattr("apsis.apsis.get_tree", build)
        with pytest.raises(OSError):
            await apsis.rerun_batch(a, "not-succeeded")

    assert len((await apsis.rerun_batch(a, "not-succeeded")).run_ids) == 3
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_instance_with_an_expected_run(tmp_path: Path) -> None:
    apsis, _, (a, b, _) = await _make_apsis(tmp_path)
    await apsis.schedule(ora.now() + 3600, Instance("b", {}), expected=True)

    batch = await apsis.rerun_batch(a, "not-succeeded")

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
        batch = await apsis.rerun_batch(a, "not-succeeded", user="alice")
        # a browser keeps the last summary it gets of each run
        sent = {m["run_summary"]["run_id"]: m["run_summary"] for m in sub.drain()}

    ids = {"id": batch.batch_id}
    header = ids | {"user": "alice", "run_id": a.run_id, "choice": "not-succeeded"}
    first, *rest = (sent[r]["rerun_batch"] for r in batch.run_ids)
    assert first == header | {"time": first["time"]}
    assert rest == [ids, ids]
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

    batch = await apsis.rerun_batch(a, "not-succeeded", user="alice")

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

    batch = await apsis.rerun_batch(loop, "not-succeeded")

    new_loop, new_under = (apsis.run_store.get(r)[1] for r in batch.run_ids)
    assert (new_loop.inst, new_under.inst) == (loop.inst, under.inst)
    assert new_under.conds == [PinnedDependency("loop", {}, run_id=new_loop.run_id)]
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_run_list_of_stopped_creation(tmp_path: Path) -> None:
    apsis, db, (a, b, c) = await _make_apsis(tmp_path)

    task = asyncio.ensure_future(apsis.rerun_batch(a, "not-succeeded", user="alice"))
    await _first_message(apsis, "b")
    (new_a,) = _job_runs(apsis, "a") - {a.run_id}
    (new_b,) = _job_runs(apsis, "b") - {b.run_id}
    # already saved part way through, as a hard stop would leave it
    header = db.run_db.get(new_a).meta["rerun_batch"]
    await apsis.shut_down()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert _job_runs(apsis, "c") == {c.run_id}
    # the stopped creation freed the instance, so the in flight rule judges it
    with pytest.raises(RunError, match=f"in rerun batch b{new_a[1:]}$"):
        await apsis.rerun_batch(a, "not-succeeded")
    assert header | {"time": None} == {
        "id": f"b{new_a[1:]}",
        "user": "alice",
        "time": None,
        "run_id": a.run_id,
        "choice": "not-succeeded",
        "run_ids": [new_a, new_b],
        "pinned": {new_b: [new_a]},
    }


@pytest.mark.asyncio
async def test_cancelled_caller_gets_the_whole_batch(tmp_path: Path) -> None:
    apsis, db, olds = await _make_apsis(tmp_path)

    task = asyncio.ensure_future(apsis.rerun_batch(olds[0], "not-succeeded"))
    await _first_message(apsis, "a")
    last = asyncio.ensure_future(_first_message(apsis, "c"))
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    with pytest.raises(RunError, match="is already being rerun$"):
        await apsis.rerun_batch(olds[0], "not-succeeded")
    await asyncio.wait_for(last, 5)

    new_ids = []
    for job_id, old in zip("abc", olds, strict=True):
        (new_id,) = _job_runs(apsis, job_id) - {old.run_id}
        new_ids.append(new_id)
    assert db.run_db.get(new_ids[0]).meta["rerun_batch"]["run_ids"] == new_ids
    assert run_log(apsis, olds[0].run_id).count(f"started rerun batch b{new_ids[0][1:]}") == 1
    # skipping the waiting runs leaves nothing running
    for run in apsis.run_store.query(state=State.waiting)[1]:
        await apsis.skip(run)
    assert asyncio.all_tasks() == {asyncio.current_task()}


@pytest.mark.asyncio
@pytest.mark.parametrize("cancel", [False, True])
async def test_batch_creation_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, cancel: bool
) -> None:
    apsis, _, (a, _, _) = await _make_apsis(tmp_path)
    started, failing = asyncio.Event(), asyncio.Event()

    async def rerun(*args: object, **kwargs: object) -> Run:
        started.set()
        await failing.wait()
        raise OSError("disk full")

    monkeypatch.setattr(apsis, "rerun", rerun)
    task = asyncio.ensure_future(apsis.rerun_batch(a, "not-succeeded"))
    await started.wait()
    if cancel:
        task.cancel()
    failing.set()

    with pytest.raises(asyncio.CancelledError if cancel else OSError):
        await task
    if cancel:
        # the error has no caller to go to
        for _ in range(5):
            await asyncio.sleep(0)
        assert "disk full" in caplog.text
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
    task = asyncio.ensure_future(apsis.rerun_batch(a, "not-succeeded"))
    await asyncio.sleep(0.1)
    assert _job_runs(apsis, "a") == {a.run_id}

    release.set()
    assert len((await task).run_ids) == 3
    await asyncio.gather(*held)
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_cancelled_wait_for_a_tree_build_frees_the_instance(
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
    task = asyncio.ensure_future(apsis.rerun_batch(a, "not-succeeded"))
    await asyncio.sleep(0.1)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    release.set()
    assert len((await apsis.rerun_batch(a, "not-succeeded")).run_ids) == 3
    await asyncio.gather(*held)
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_run_that_fails_to_bind_joins_batch(tmp_path: Path) -> None:
    apsis, db, (a, _, _) = await _make_apsis(tmp_path)
    program = {"type": "procstar-shell", "command": "{{ nope }}", "group_id": "default"}
    apsis.jobs = Jobs(_chain(program), db.job_db)

    batch = await apsis.rerun_batch(a, "not-succeeded")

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
async def test_run_added_while_creating(tmp_path: Path) -> None:
    apsis, db, (a, _, _) = await _make_apsis(tmp_path)

    async def add_run() -> str:
        """Finishes the batch's first run and adds a run to the batch, as a retry would."""
        await _first_message(apsis, "a")
        (new_a,) = _job_runs(apsis, "a") - {a.run_id}
        await apsis.skip(apsis.run_store.get(new_a)[1])
        apsis.add_to_batch(f"b{new_a[1:]}", "r999")
        return new_a

    new_a, batch = await asyncio.gather(add_run(), apsis.rerun_batch(a, "not-succeeded"))

    run_ids = db.run_db.get(new_a).meta["rerun_batch"]["run_ids"]
    assert sorted(run_ids) == sorted([*batch.run_ids, "r999"])
    assert "r999" not in batch.run_ids
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_add_to_missing_batch(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    apsis, _, _ = await _make_apsis(tmp_path)

    apsis.add_to_batch("b999", "r1000")

    assert "no first run of rerun batch b999, not listing r1000" in caplog.messages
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
async def test_cancel_run_that_stops_waiting(tmp_path: Path) -> None:
    apsis, _, (a, b, _) = await _make_apsis(tmp_path)
    batch = await apsis.rerun_batch(a, "not-succeeded")
    new_a, new_b, new_c = batch.run_ids
    _, run = apsis.run_store.get(new_c)
    newest = await apsis.rerun(b, time=ora.now() + 3600)
    apsis.add_to_batch(batch.batch_id, newest.run_id)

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
    batch = await apsis.rerun_batch(a, "not-succeeded")

    async def add_run() -> str:
        """Adds a scheduled run to the batch part way through the cancel, as a retry would."""
        await _first_message(apsis, "c")
        later = await apsis.rerun(b, time=ora.now() + 3600)
        apsis.add_to_batch(batch.batch_id, later.run_id)
        return later.run_id

    later, run_ids = await asyncio.gather(add_run(), apsis.cancel_batch(batch.batch_id))

    assert run_ids == [*batch.run_ids[::-1], later]
    assert apsis.run_store.get(later)[1].state == State.skipped
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_cancel_fan_out(tmp_path: Path) -> None:
    apsis, db, (a, _, _) = await _make_apsis(tmp_path)
    # b and c both depend on a
    apsis.jobs = Jobs(_chain(c_upstream="a"), db.job_db)
    # the tree is read from runs, so c needs one that depends on a
    await apsis.skip(await apsis.schedule(None, Instance("c", {})))
    batch = await apsis.rerun_batch(a, "not-succeeded")
    new_a, new_b, new_c = batch.run_ids

    run_ids = await apsis.cancel_batch(batch.batch_id, user="alice")

    assert run_ids == [new_c, new_b, new_a]
    for run_id in run_ids:
        assert f"cancelled rerun batch {batch.batch_id} by alice" in run_log(apsis, run_id)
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
    batch = await apsis.rerun_batch(a, "not-succeeded")
    new_a, new_b, new_c, new_d = batch.run_ids
    # b fails once a runs, and its retry joins the batch
    with apsis.run_store.publisher.subscription(
        predicate=lambda m: m.job_id == "b" and m.state == State.scheduled
    ) as sub:
        await apsis.start(apsis.run_store.get(new_a)[1])
        await anext(sub)
    retry = db.run_db.get(new_a).meta["rerun_batch"]["run_ids"][-1]

    run_ids = await apsis.cancel_batch(batch.batch_id, user="alice")

    assert run_ids == [new_d, new_c, retry]
    for run_id in run_ids:
        assert f"cancelled rerun batch {batch.batch_id} by alice" in run_log(apsis, run_id)
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_cancel_run_being_started(tmp_path: Path) -> None:
    apsis, _, (a, b, _) = await _make_apsis(tmp_path)
    batch = await apsis.rerun_batch(a, "not-succeeded")
    later = await apsis.rerun(b, time=ora.now() + 3600)
    apsis.add_to_batch(batch.batch_id, later.run_id)
    # off the schedule but not started, as the scheduled loop leaves a due run
    apsis.scheduled.unschedule(later)

    run_ids = await apsis.cancel_batch(batch.batch_id)

    assert run_ids == batch.run_ids[::-1]
    assert apsis.run_store.get(later.run_id)[1].state == State.scheduled
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_cancel_run_that_starts_after_being_read(tmp_path: Path) -> None:
    apsis, _, (a, b, _) = await _make_apsis(tmp_path)
    batch = await apsis.rerun_batch(a, "not-succeeded")
    later, newest = [await apsis.rerun(b, time=ora.now() + 3600) for _ in range(2)]
    for run in (later, newest):
        apsis.add_to_batch(batch.batch_id, run.run_id)

    async def start() -> None:
        """Starts a run after the cancel has read it and before it skips it."""
        # the cancel reads every run and then skips the newest first
        await _first_message(apsis, "b")
        await apsis.start(later)

    _, run_ids = await asyncio.gather(start(), apsis.cancel_batch(batch.batch_id))

    assert run_ids == [newest.run_id, later.run_id, *batch.run_ids[::-1]]
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_cancel_batch_whose_first_run_is_archived(tmp_path: Path) -> None:
    apsis, db, (a, b, _) = await _make_apsis(tmp_path)
    batch = await apsis.rerun_batch(a, "not-succeeded")

    async def add_and_archive() -> str:
        """Adds a run during the cancel, and archives the first run once it's skipped."""
        await _first_message(apsis, "c")
        later = await apsis.rerun(b, time=ora.now() + 3600)
        apsis.add_to_batch(batch.batch_id, later.run_id)
        await _first_message(apsis, "a")
        db.archive(tmp_path / "archive.db", [batch.run_ids[0]])
        return later.run_id

    later, run_ids = await asyncio.gather(add_and_archive(), apsis.cancel_batch(batch.batch_id))

    assert run_ids == [*batch.run_ids[::-1], later]
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_odd_batch_id(tmp_path: Path) -> None:
    apsis, _, (a, _, _) = await _make_apsis(tmp_path)
    batch = await apsis.rerun_batch(a, "not-succeeded")
    active = [r.run_id for r in apsis.run_store.get_active_runs()]

    for batch_id in (f"b0{batch.batch_id[1:]}", "b" + "9" * 30):
        with pytest.raises(LookupError):
            apsis.get_batch(batch_id)
        with pytest.raises(LookupError):
            await apsis.cancel_batch(batch_id)

    # no second copy of the first run was loaded
    assert [r.run_id for r in apsis.run_store.get_active_runs()] == active
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_batch_without_pins_listing_a_missing_run(tmp_path: Path) -> None:
    apsis, _, (a, b, _) = await _make_apsis(tmp_path)
    batch = await apsis.rerun_batch(a, "not-succeeded")
    later = await apsis.rerun(b, time=ora.now() + 3600)
    apsis.add_to_batch(batch.batch_id, later.run_id)
    apsis.add_to_batch(batch.batch_id, "r999")
    # a batch from before pins were recorded
    _, first = apsis.run_store.get(batch.run_ids[0])
    del first.meta["rerun_batch"]["pinned"]
    apsis.run_store.update(first, ora.now())
    listed = [*batch.run_ids, later.run_id]

    read = apsis.get_batch(batch.batch_id)

    assert [(r["run_id"], r["pinned"]) for r in read["runs"]] == [(r, []) for r in listed]
    assert read["counts"] == {"waiting": 3, "scheduled": 1}
    assert await apsis.cancel_batch(batch.batch_id) == listed[::-1]
    await apsis.shut_down()


def test_print_batch_tree() -> None:
    con = rich.console.Console(theme=THEME)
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
        "choice": "always",
        "runs": runs,
        "counts": {"success": 4},
    }

    with con.capture() as capture:
        print_batch_tree(batch, con)

    assert capture.get().splitlines() == [
        f"rerun batch b4: always rerun of r1 by alice at {format_time(time)}",
        "4 success",
        "[+] r4 a() success  waits on r2",
        "  [+] r5 b() success",
        "  [+] r6 c() success  also waits on r5",
        "[+] r7 d() success",
    ]


def test_print_changed() -> None:
    con = rich.console.Console(theme=THEME)
    batch = {"id": "b4", "run_ids": ["r4"], "changed": [{"job_id": "load", "args": {}}]}

    with con.capture() as capture:
        print_rerun_batch(batch, con)

    assert capture.get().splitlines() == [
        "rerun batch b4: r4",
        "not rerunning load(), it can't be rerun now",
    ]
