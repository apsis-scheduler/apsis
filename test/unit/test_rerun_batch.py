"""
Tests creating a rerun batch while other things happen.
"""

import asyncio
from contextlib import AbstractContextManager
from pathlib import Path
import sqlite3
import time
from types import SimpleNamespace
from typing import Any

import ora
import pytest
from sanic.request import RequestParameters
import ujson

from apsis.apsis import Apsis
from apsis.cond.base import ConstantCondition
from apsis.cond.dependency import PinnedDependency
from apsis.config import check
from apsis.downstream import Batch
from apsis.jobs import InMemoryJobs, Jobs, Retry, jso_to_job
from apsis.runs import Instance, Run, RunError
from apsis.service import api
from apsis.sqlite import SqliteDB
from apsis.states import State
from test.unit.test_refresh import finished, run_log

# -------------------------------------------------------------------------------

NO_OP = {"type": "no-op"}
NEVER = {"type": "const", "value": False}


def _dep(job_id: str) -> dict:
    return {"type": "dependency", "job_id": job_id}


def _jobs(conds: dict[str, list[dict]], **programs: dict) -> InMemoryJobs:
    """Returns jobs with `conds`, running the program in `programs` or a no-op."""
    # loading a job empties its dicts
    jsos = {
        j: {"program": dict(programs.get(j, NO_OP)), "condition": [dict(c) for c in cs]}
        for j, cs in conds.items()
    }
    return InMemoryJobs([jso_to_job(jso, j) for j, jso in jsos.items()])


def _chain(**programs: dict) -> InMemoryJobs:
    """Returns jobs a, b which depends on a, and c which depends on b."""
    return _jobs({"a": [NEVER], "b": [_dep("a")], "c": [_dep("b")]}, **programs)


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


async def _make_succeeded(tmp_path: Path, upstream: dict[str, str]) -> tuple[Apsis, dict[str, Run]]:
    """Returns succeeded runs of a and of jobs that depend on `upstream`."""
    apsis, db, _ = await _make_apsis(tmp_path)
    conds = {"a": [NEVER]} | {j: [_dep(u) for u in ups] for j, ups in upstream.items()}
    apsis.jobs = Jobs(_jobs(conds), db.job_db)
    runs = {j: await apsis.schedule(None, Instance(j, {})) for j in conds}
    # downstream first, so none is skipped for its upstream
    for run in reversed(runs.values()):
        await apsis.skip(run)
        await apsis.mark(run, State.success)
    return apsis, runs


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


def _insts(job_ids: str) -> list[Instance]:
    return [Instance(j, {}) for j in job_ids]


def _job_ids(apsis: Apsis, batch: Batch) -> str:
    """Returns the job of each run `batch` created."""
    return "".join(apsis.run_store.get(r)[1].inst.job_id for r in batch.run_ids)


def _job_runs(apsis: Apsis, job_id: str) -> set[str]:
    return {r.run_id for r in apsis.run_store.query(job_id=job_id)[1]}


def _subscription(apsis: Apsis, job_id: str) -> AbstractContextManager[Any]:
    """Returns a subscription to the changes of runs of `job_id`."""
    return apsis.run_store.publisher.subscription(predicate=lambda m: m.job_id == job_id)


async def _first_message(apsis: Apsis, job_id: str) -> None:
    """Returns at the first event loop step after a run of `job_id` changes."""
    with _subscription(apsis, job_id) as sub:
        await anext(sub)


async def _loop_steps(count: int) -> None:
    """Returns after `count` event loop steps."""
    for _ in range(count):
        await asyncio.sleep(0)


@pytest.mark.asyncio
async def test_instances_changed_while_creating(tmp_path: Path) -> None:
    upstream = {"b": "a", "c": "b", "d": "a", "e": "d", "f": "a"}
    apsis, runs = await _make_succeeded(tmp_path, upstream)
    expected = await apsis.schedule(ora.now() + 3600, Instance("b", {}), expected=True)

    async def change() -> None:
        """Starts the expected run of b and reruns d and f."""
        # the batch yields after creating its run of b
        await _first_message(apsis, "b")
        await apsis.start(expected)
        # skipping a scheduled run doesn't yield, so these land before the batch goes on
        later = ora.now() + 3600
        # d has an unfinished run behind a newer finished one
        await apsis.rerun(runs["d"], time=later)
        for job_id in "df":
            await apsis.skip(await apsis.rerun(runs[job_id], time=later))

    _, batch = await asyncio.gather(change(), _create(apsis, runs["a"], "everything"))

    # e needs d which is left alone
    assert _job_ids(apsis, batch) == "abc"
    assert batch.changed == _insts("dfe")
    # an instance left alone doesn't stop the batch
    assert not any("stopped part way" in m for m in run_log(apsis, batch.run_ids[0]))
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_instance_whose_newest_run_cannot_be_read(tmp_path: Path) -> None:
    apsis, db, (a, _, c) = await _make_apsis(tmp_path)
    _make_unreadable(db, c.run_id)

    batch = await _create(apsis, a, "not-succeeded")

    assert _job_ids(apsis, batch) == "ab"
    assert batch.changed == _insts("c")
    assert "not rerunning c(), it can't be rerun now" in run_log(apsis, batch.run_ids[0])
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_named_instance_not_rerun(tmp_path: Path) -> None:
    apsis, _, (a, _, _) = await _make_apsis(tmp_path)

    # b isn't named so c is missing its parent, and there's no d or e in the tree
    batch = await _create(apsis, a, "not-succeeded", include=set(_insts("cde")))

    assert _job_ids(apsis, batch) == "a"
    changed = apsis.get_batch(batch.batch_id)["changed"]
    assert changed == [{"job_id": j, "args": {}} for j in "cde"]
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_only_a_run_asked_about_refuses_when_expected(tmp_path: Path) -> None:
    apsis, _, _ = await _make_apsis(tmp_path)
    ahead = await apsis.schedule(ora.now() + 3600, Instance("a", {}), expected=True)
    # as a hard kill part way through scheduling leaves it
    new = Run(Instance("a", {}))
    apsis.run_store.add(new)

    with pytest.raises(RunError, match=f"has a run in flight, {ahead.run_id}$"):
        await apsis.rerun_batch(ahead, "not-succeeded")
    batch = await _create(apsis, new, "not-succeeded")

    assert _job_ids(apsis, batch) == "abc"
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_batch_while_another_builds_its_tree_refuses(tmp_path: Path) -> None:
    apsis, _, (a, b, _) = await _make_apsis(tmp_path)
    first = asyncio.ensure_future(_create(apsis, a, "not-succeeded"))
    # the first has started its tree build
    await _loop_steps(1)
    with pytest.raises(RunError, match=r"^a\(\) is already being rerun$"):
        await apsis.rerun_batch(a, "not-succeeded")
    # the first is still building its tree
    await _loop_steps(6)

    with pytest.raises(RunError) as refusal:
        await apsis.rerun_batch(b, "not-succeeded")

    batch = await first
    assert str(refusal.value) == f"b() is already being rerun in rerun batch {batch.batch_id}"
    assert _job_ids(apsis, batch) == "abc"
    assert len(_job_runs(apsis, "b")) == 2
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_rerun_while_building_the_tree_refuses(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    apsis, _, (a, _, _) = await _make_apsis(tmp_path)
    task = asyncio.ensure_future(apsis.rerun_batch(a, "not-succeeded", rerun_root=False))
    await _loop_steps(15)
    other = await apsis.rerun(a)

    with pytest.raises(RunError, match=rf"^a\(\) has a run in flight, {other.run_id}$"):
        await task

    assert [len(_job_runs(apsis, j)) for j in "abc"] == [2, 1, 1]
    # a refusal isn't logged like a failed task
    assert not any(r.exc_info for r in caplog.records)
    # the refusal freed the instance
    await apsis.skip(other)
    assert (await apsis.rerun_batch(a, "not-succeeded", rerun_root=False)).run_ids
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_cancelled_caller_frees_the_instance(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    apsis, _, (a, _, _) = await _make_apsis(tmp_path)

    async def fail(*_: object, **__: object) -> None:
        raise asyncio.CancelledError

    with monkeypatch.context() as patch:
        patch.setattr("apsis.apsis.get_tree", fail)
        with pytest.raises(asyncio.CancelledError):
            await apsis.rerun_batch(a, "not-succeeded")

    assert len((await _create(apsis, a, "not-succeeded")).run_ids) == 3
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_run_summaries_of_batch(tmp_path: Path) -> None:
    apsis, db, (a, _, _) = await _make_apsis(tmp_path)

    def stored() -> tuple:
        run = db.run_db.get(a.run_id)
        return run.state, run.timestamp, run.times, run.meta

    before, log = stored(), run_log(apsis, a.run_id)
    with apsis.summary_publisher.subscription() as sub:
        batch = await _create(apsis, a, "not-succeeded", user="alice")
        # a browser keeps the last summary it gets of each run
        sent = {m["run_summary"]["run_id"]: m["run_summary"] for m in sub.drain()}

    # the run asked about only gets a log line
    assert stored() == before
    assert run_log(apsis, a.run_id) == [*log, f"started rerun batch {batch.batch_id} by alice"]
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
async def test_runs_of_stopped_creation(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    apsis, _, (a, _, c) = await _make_apsis(tmp_path)
    held, _ = _hold_creation(monkeypatch, apsis, "c")

    batch = await apsis.rerun_batch(a, "not-succeeded")
    await held.wait()
    new_a, new_b = batch.run_ids
    await apsis.shut_down()

    assert _job_runs(apsis, "c") == {c.run_id}
    assert f"rerun batch b{new_a[1:]} stopped part way, without c()" in run_log(apsis, new_a)
    # saved part way through, as a hard stop would leave it
    restarted = Apsis(apsis.cfg, _chain(), SqliteDB.open(tmp_path / "apsis.db"))
    read = restarted.get_batch(f"b{new_a[1:]}")
    assert [(r["run_id"], r["pinned"]) for r in read["runs"]] == [(new_a, []), (new_b, [new_a])]
    assert (read["creating"], read["interrupted"], "changed" in read) == (False, True, False)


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
    with pytest.raises(RunError, match=f"^rerun batch {batch_id} is still being created$"):
        await apsis.cancel_batch(batch_id)

    release.set()
    await _created(apsis, Batch(batch_id))
    read = apsis.get_batch(batch_id)
    assert (read["creating"], read["changed"], read["counts"]) == (False, [], {"waiting": 3})
    assert "interrupted" not in read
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
async def test_run_that_fails_to_bind_joins_batch(tmp_path: Path) -> None:
    apsis, db, (a, _, _) = await _make_apsis(tmp_path)
    program = {"type": "procstar-shell", "command": "{{ nope }}", "group_id": "default"}
    apsis.jobs = Jobs(_chain(b=program), db.job_db)

    batch = await _create(apsis, a, "not-succeeded")

    _, new_b, new_c = (apsis.run_store.get(r)[1] for r in batch.run_ids)
    assert new_b.state == State.error
    assert new_b.meta["rerun_batch"] == {"id": batch.batch_id}
    assert new_c.conds == [PinnedDependency("b", {}, run_id=new_b.run_id)]
    # b errored before c's wait started, so c is skipped within a few loop steps
    await _loop_steps(10)
    assert new_c.state == State.skipped
    assert new_c.meta["state_reason"] == f"upstream run {new_b.run_id} of b() is error"
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_pinned_wait(tmp_path: Path) -> None:
    apsis, _, _ = await _make_apsis(tmp_path)
    a = await apsis.schedule(None, Instance("a", {}))
    missing = PinnedDependency("a", {}, run_id="r999")
    assert await missing.wait(apsis.run_store) == missing.Transition(
        State.error, "no run r999 of a()"
    )

    # a run passes through an unfinished state before the wait wakes
    cond = PinnedDependency("a", {}, run_id=a.run_id, states=State.running)
    wait = asyncio.ensure_future(cond.wait(apsis.run_store))
    # the wait reads the run and blocks
    await asyncio.sleep(0)
    for state in (State.starting, State.running, State.success):
        apsis._transition(a, state)

    assert await wait is True
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_cancel_batch_with_a_pending_retry(tmp_path: Path) -> None:
    apsis, db, (a, _, _) = await _make_apsis(tmp_path)
    conds = {"a": [NEVER], "b": [_dep("a")], "c": [_dep("b")], "d": [_dep("c")]}
    apsis.jobs = Jobs(_jobs(conds, b={"type": "no-op", "success": False}), db.job_db)
    apsis.jobs.get_job("b").retry = Retry(1, 300)
    await apsis.skip(await apsis.schedule(None, Instance("d", {})))
    batch = await _create(apsis, a, "not-succeeded")
    new_a, new_b, new_c, new_d = batch.run_ids
    # b fails once a runs, and its retry joins the batch
    with _subscription(apsis, "b") as sub:
        await apsis.start(apsis.run_store.get(new_a)[1])
        while (await anext(sub)).state != State.scheduled:
            pass
    retry = apsis.get_batch(batch.batch_id)["runs"][-1]
    assert (retry["job_id"], retry["pinned"]) == ("b", [new_a])

    run_ids = await apsis.cancel_batch(batch.batch_id, user="alice")

    assert run_ids == [new_d, new_c, retry["run_id"]]
    for run_id in run_ids:
        assert f"cancelled rerun batch {batch.batch_id} by alice" in run_log(apsis, run_id)
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_start_whose_write_fails(tmp_path: Path) -> None:
    apsis, db, _ = await _make_apsis(tmp_path)
    later = await apsis.schedule(ora.now() + 3600, Instance("a", {}), expected=True)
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
    alter(*(f"CREATE TRIGGER fail_{e} BEFORE {e} ON run_summary {fail}" for e in events))
    with pytest.raises(sqlite3.IntegrityError, match="disk full"):
        await apsis.start(run)
    alter(*(f"DROP TRIGGER fail_{e}" for e in events))

    # neither the run nor its summary was saved
    assert stored() == rows
    assert fields() == before
    assert [(r, r.state) for r in apsis.scheduled.get_runs()] == [(later, State.scheduled)]
    await apsis.start(apsis.run_store.get(later.run_id)[1])
    assert db.run_db.get(later.run_id).state == State.waiting
    await apsis.shut_down()


@pytest.mark.asyncio
async def test_time_limit_counts_from_the_pinned_waits(tmp_path: Path) -> None:
    apsis, db, _ = await _make_apsis(tmp_path)
    ready = {"type": "const", "value": True}
    conds = {"a": [], "b": [_dep("a")], "c": [ready, NEVER, _dep("a")]}
    apsis.jobs = Jobs(_jobs(conds), db.job_db)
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
async def test_batch_with_an_unreadable_run(tmp_path: Path) -> None:
    apsis, db, (a, _, _) = await _make_apsis(tmp_path)
    batch = await _create(apsis, a, "not-succeeded")
    new_a, new_b, new_c = batch.run_ids
    await apsis.skip(apsis.run_store.get(new_c)[1])
    _make_unreadable(db, new_c)

    assert await apsis.cancel_batch(batch.batch_id) == [new_b, new_a]

    _make_unreadable(db, new_a)
    assert apsis.get_batches(None, 1) == {"batches": [], "more": False}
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
    # an arg whose name and value would break a json path or a quoted string
    odd = ('a."b"[0]$%', "c'\\d/é=%")
    # the oldest batch is outside the lookback and the middle one changed last
    for batch, age, date in ((first, 90000, "1"), (second, 0, "2")):
        _, run = apsis.run_store.get(batch.run_ids[0])
        run.meta["rerun_batch"]["args"] = dict([odd, ("date", date)])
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
    middle = ora.Time(page["batches"][1]["time"])
    for filters, expected in (
        ({"user": "alice"}, [first]),
        ({"run_id": b.run_id}, [second]),
        # a run that is in the batch and isn't its first
        ({"run_id": second.run_ids[1]}, [second]),
        ({"args": [odd]}, [second, first]),
        ({"args": [odd, ("date", "1")]}, [first]),
        ({"since": middle, "ascending": True}, [second, third]),
        ({"since": middle}, [third, second]),
        ({"until": middle}, [first]),
        ({"states": [State.skipped]}, [second, first]),
        ({"jobs": ["b"]}, [second, first]),
        ({"jobs": ["a", "b"]}, []),
        # one run has to match both
        ({"jobs": ["b"], "states": [State.skipped, State.failure]}, [first]),
    ):
        found = apsis.get_batches(None, 3, **filters)["batches"]
        assert [x["id"] for x in found] == [x.batch_id for x in expected], filters
    with pytest.raises(ValueError, match="invalid before: b01"):
        apsis.get_batches("b01", 1)
    # a page is still filled past a batch whose first run is archived
    await apsis.cancel_batch(third.batch_id)
    db.archive(tmp_path / "archive.db", third.run_ids)
    assert [x["id"] for x in apsis.get_batches(None, 1)["batches"]] == [second.batch_id]
    await apsis.shut_down()


@pytest.mark.parametrize(
    "query, filters",
    [
        ({}, {}),
        (
            {
                "job": ["load", "prices"],
                "state": ["failure"],
                "user": ["alice"],
                "run_id": ["r1"],
                "arg": ["date=1", "note=a=b"],
                "since": ["2026-01-01T00:00:00Z"],
                "order": ["asc"],
            },
            {
                "jobs": ["load", "prices"],
                "states": [State.failure],
                "user": "alice",
                "run_id": "r1",
                "args": [("date", "1"), ("note", "a=b")],
                "since": ora.Time("2026-01-01T00:00:00Z"),
                "ascending": True,
            },
        ),
        ({"limit": ["0"]}, None),
        ({"state": ["failed"]}, None),
        ({"until": ["yesterday"]}, None),
        ({"arg": ["date"]}, None),
        ({"order": ["up"]}, None),
        ({"order": ["asc"], "before": ["b1"]}, None),
    ],
)
@pytest.mark.asyncio
async def test_rerun_batches_query(query: dict[str, list[str]], filters: dict | None) -> None:
    asked = []

    def get_batches(before: str | None, limit: int, **filters: Any) -> dict:
        asked.append((before, limit, filters))
        return {}

    app = SimpleNamespace(apsis=SimpleNamespace(get_batches=get_batches))

    response = await api.rerun_batches(SimpleNamespace(args=RequestParameters(query), app=app))

    assert response.status == (400 if filters is None else 200)
    unset = {"jobs": [], "states": [], "user": None, "run_id": None, "args": []}
    unset |= {"since": None, "until": None, "ascending": False}
    assert asked == ([] if filters is None else [(None, 50, unset | filters)])
