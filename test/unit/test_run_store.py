"""
Tests for RunStore with real SQLite database.
"""

from collections.abc import Iterable
from pathlib import Path

import ora
import random
import sqlite3
import ujson

import pytest

import apsis.runs
import apsis.sqlite
from apsis.runs import Instance, Run, RunStore
from apsis.sqlite import SqliteDB
from apsis.states import State


def test_runs_by_job(tmp_path):
    """Test RunStore query filtering by job_id with expected runs."""
    # Setup database
    db_path = tmp_path / "apsis.db"
    SqliteDB.create(path=db_path)
    db = SqliteDB.open(db_path)

    rnd = random.Random(0)
    n = 1000

    job_ids = [f"job{i:02d}" for i in range(100)]
    rnd.shuffle(job_ids)

    # Create a random run store and add a bunch of runs.
    run_store = RunStore(db, lookback=86400)
    for _ in range(n):
        run = Run(Instance(rnd.choice(job_ids), {}), expected=True)
        run_store.add(run)

    query = lambda *a, **k: run_store.query(*a, **k)[1]

    run_ids = [r.run_id for r in query()]
    assert len(run_ids) == n

    # Confirm that they are all available by job.
    runs = query()
    for run in runs:
        assert run in query(job_id=run.inst.job_id)

    # Now remove some runs.
    for run_id in rnd.sample(run_ids, len(run_ids) // 5):
        run_store.remove(run_id)
        run_ids.remove(run_id)

    assert set(r.run_id for r in query()) == set(run_ids)

    # Confirm that they are all available by job.
    for run_id in run_ids:
        _, run = run_store.get(run_id)
        assert run in query(job_id=run.inst.job_id)

    # Confirm that no extraneous jobs are left.
    r = set.union(*(set(r.run_id for r in query(job_id=j)) for j in job_ids))
    assert r == set(run_ids)

    # Now remove some more runs.
    for run_id in rnd.sample(run_ids, len(run_ids) // 4):
        run_store.remove(run_id)
        run_ids.remove(run_id)

    assert set(r.run_id for r in query()) == set(run_ids)

    # Confirm that they are all available by job.
    for run_id in run_ids:
        _, run = run_store.get(run_id)
        assert run in query(job_id=run.inst.job_id)

    # Confirm that no extraneous jobs are left.
    r = set.union(*(set(r.run_id for r in query(job_id=j)) for j in job_ids))
    assert r == set(run_ids)


def test_run_store_populate(tmp_path):
    """
    Tests a RunStore populated from existing runs in the database.

    Simulates loading runs from SQLite that were persisted in a previous session.
    These runs are NOT in __expected_runs, so remove() doesn't apply.
    """
    # Setup database
    db_path = tmp_path / "apsis.db"
    SqliteDB.create(path=db_path)
    db = SqliteDB.open(db_path)

    rnd = random.Random(0)
    n = 1000

    job_ids = [f"job{i:02d}" for i in range(100)]
    rnd.shuffle(job_ids)

    # Set a base timestamp for runs that's definitely in the past.
    base_timestamp = ora.now() - 3600  # 1 hour ago

    # Pre-populate the database with runs (simulating previous session).
    # These are persisted (expected=False) so they go into the DB.
    def make_run():
        inst = Instance(rnd.choice(job_ids), {})
        run = Run(inst, expected=False)
        run.run_id = db.next_run_id_db.get_next_run_id()
        run.timestamp = base_timestamp
        run.state = State.success
        run.times = {State.success.name: run.timestamp}
        run.meta = {}
        db.run_db.upsert(run)
        return run

    runs = [make_run() for _ in range(n)]
    run_ids = {r.run_id for r in runs}
    assert len(run_ids) == len(runs)

    # Create a new run store with a lookback window that covers the runs.
    run_store = RunStore(db, lookback=7200)

    # Query each run by run ID.
    for run in runs:
        result = list(run_store.query(run_ids=run.run_id)[1])
        assert len(result) == 1
        assert result[0].run_id == run.run_id
        assert result[0].inst.job_id == run.inst.job_id

        assert run.run_id in run_store

    assert "r666666666" not in run_store

    # Query runs by job ID.
    for job_id in job_ids:
        q = set(run_store.query(job_id=job_id)[1])
        expected = {r for r in runs if r.inst.job_id == job_id}
        # Compare by run_id since objects may be different instances
        assert {r.run_id for r in q} == {r.run_id for r in expected}


def _make_store(tmp_path, lookback=None):
    db_path = tmp_path / "apsis.db"
    SqliteDB.create(path=db_path)
    return RunStore(SqliteDB.open(db_path), lookback=lookback)


def _transition(store, run, state, **kw_args):
    """Replicates the relevant part of Apsis._transition."""
    time = ora.now()
    if run.expected and state not in {State.new, State.scheduled}:
        run.expected = False
    run._transition(time, state, **kw_args)
    store.update(run, time)


def _schedule(store, run):
    store.add(run)
    _transition(store, run, State.scheduled)


def test_run_store_query_with_args(tmp_path):
    store = _make_store(tmp_path)
    run = Run(Instance("job", {"k": "1", "j": "2"}), expected=True)
    _schedule(store, run)

    result = list(store.query(with_args={"k": "1"})[1])
    assert [r.run_id for r in result] == [run.run_id]

    result = list(store.query(with_args={"k": "other"})[1])
    assert result == []


def test_expected_runs_by_job_through_every_change(tmp_path: Path) -> None:
    store = _make_store(tmp_path)

    def check(**jobs: list[Run]) -> None:
        """Checks that lookups by each job find just its expected runs, in order."""
        for job_id, runs in jobs.items():
            assert store.get_expected_runs(job_id) == runs
            assert store.count_runs(job_id=job_id, state=State.scheduled) == len(runs)
            _, found = store.query(job_id=job_id, state=State.scheduled)
            assert found == runs

    a0, a1, b0 = (Run(Instance(j, {}), expected=True) for j in "aab")
    for run in (a0, a1, b0):
        _schedule(store, run)
    check(a=[a0, a1], b=[b0])

    # a change that leaves it expected keeps its place
    store.update(a0, ora.now())
    check(a=[a0, a1], b=[b0])

    # starting
    _transition(store, a0, State.waiting)
    check(a=[a1], b=[b0])

    # unscheduling the last one of a job, then scheduling another
    store.remove(b0.run_id)
    check(a=[a1], b=[])
    b1 = Run(Instance("b", {}), expected=True)
    _schedule(store, b1)
    check(a=[a1], b=[b1])


def test_run_store_query_no_duplicates_after_transition(tmp_path):
    """After a run leaves scheduled, query() must return it exactly once."""
    store = _make_store(tmp_path)
    run = Run(Instance("job", {"x": "1"}), expected=True)
    _schedule(store, run)

    _transition(store, run, State.waiting)

    result = list(store.query(job_id="job")[1])
    assert [r.run_id for r in result] == [run.run_id]

    for state in (State.starting, State.running, State.success):
        _transition(store, run, state)
    result = list(store.query()[1])
    assert [r.run_id for r in result] == [run.run_id]


def test_run_store_query_run_ids_in_memory_and_db(tmp_path: Path) -> None:
    store = _make_store(tmp_path)
    expected = Run(Instance("job", {}), expected=True)
    _schedule(store, expected)
    active = store.get(_make_active(store))[1]
    finished = _persist_run(store, "job")
    _persist_run(store, "job")

    _, runs = store.query(run_ids=[expected.run_id, active.run_id, finished.run_id])

    assert sorted(r.run_id for r in runs) == [expected.run_id, active.run_id, finished.run_id]
    # in memory runs are the shared objects
    assert all(any(r is m for r in runs) for m in (expected, active))


def test_run_store_finished_run_not_in_memory(tmp_path):
    """A finished run must not be retained in the in-memory expected map."""
    store = _make_store(tmp_path)
    run = Run(Instance("job", {}), expected=True)
    _schedule(store, run)
    for state in (State.waiting, State.starting, State.running, State.success):
        _transition(store, run, state)

    expected_map = store._RunStore__expected_runs
    assert run.run_id not in expected_map


def test_run_store_count_runs_no_double_count(tmp_path):
    """count_runs() must count each physical run once."""
    store = _make_store(tmp_path)
    run = Run(Instance("job", {}), expected=True)
    _schedule(store, run)
    _transition(store, run, State.waiting)

    assert store.count_runs() == 1


def test_run_store_get_stats_does_not_query_db(tmp_path):
    """
    get_stats() must not count runs in the DB.

    That query scans the runs table, which blocks the event loop for tens of
    seconds on a large database.  See RunStore.get_stats().
    """
    store = _make_store(tmp_path)
    run = Run(Instance("job", {}), expected=True)
    _schedule(store, run)
    _transition(store, run, State.waiting)

    def fail(*args, **kwargs):
        raise AssertionError("get_stats() must not count runs in the DB")

    store._RunStore__run_db.count_runs = fail

    stats = store.get_stats()
    assert stats["num_active_runs"] == 1
    assert "num_runs" not in stats


def test_run_store_query_since_filters_expected(tmp_path):
    """query(since=...) must filter expected (in-memory) runs by timestamp."""
    store = _make_store(tmp_path)

    early = Run(Instance("job", {"n": "0"}), expected=True)
    _schedule(store, early)

    # advance time so second run gets a later timestamp
    late = Run(Instance("job", {"n": "1"}), expected=True)
    _schedule(store, late)

    # since= the later run's timestamp should exclude the earlier one
    result = list(store.query(since=late.timestamp)[1])
    assert [r.run_id for r in result] == [late.run_id]


def test_run_store_count_runs(tmp_path):
    """count_runs() must count both expected (in-memory) and persisted (DB) runs."""
    store = _make_store(tmp_path)

    # two expected runs for "jobA"
    a1 = Run(Instance("jobA", {"k": "1"}), expected=True)
    _schedule(store, a1)
    a2 = Run(Instance("jobA", {"k": "2"}), expected=True)
    _schedule(store, a2)

    # one expected run for "jobB"
    b1 = Run(Instance("jobB", {"k": "1"}), expected=True)
    _schedule(store, b1)

    # all three are expected (in-memory only)
    assert store.count_runs() == 3
    assert store.count_runs(job_id="jobA") == 2
    assert store.count_runs(job_id="jobB") == 1
    assert store.count_runs(job_id="jobC") == 0

    # transition a1 through to success — persists to DB, leaves expected map
    for state in (State.waiting, State.starting, State.running, State.success):
        _transition(store, a1, state)

    # a1 is now in DB, a2 still in memory
    assert store.count_runs(job_id="jobA") == 2
    assert store.count_runs(job_id="jobA", state=(State.success,)) == 1
    assert store.count_runs(job_id="jobA", state=(State.scheduled,)) == 1

    # filter by args
    assert store.count_runs(job_id="jobA", args={"k": "1"}) == 1
    assert store.count_runs(job_id="jobA", args={"k": "2"}) == 1
    assert store.count_runs(job_id="jobA", args={"k": "99"}) == 0


def test_run_store_limit_lookback(tmp_path):
    """Test limit_lookback parameter controls whether lookback window is applied."""
    db_path = tmp_path / "apsis.db"
    SqliteDB.create(path=db_path)
    db = SqliteDB.open(db_path)

    now = ora.now()
    lookback = 3600  # 1 hour

    # Create store with lookback window
    store = RunStore(db, lookback=lookback)

    # Create an old run beyond the lookback window
    old = Run(Instance("job", {"n": "old"}))
    store.add(old)
    _transition(store, old, State.scheduled)
    _transition(store, old, State.waiting)
    _transition(store, old, State.starting)
    _transition(store, old, State.running)

    # Backdate it to beyond lookback window
    old.timestamp = now - 2 * lookback
    store.update(old, old.timestamp)

    # Create a recent run within lookback window
    recent = Run(Instance("job", {"n": "recent"}))
    store.add(recent)
    _transition(store, recent, State.scheduled)

    # With limit_lookback=True (default), should only see recent run from DB
    _, runs_with_lookback = store.query(job_id="job", limit_lookback=True)
    run_ids_with = {r.run_id for r in runs_with_lookback}
    assert recent.run_id in run_ids_with, "recent run should be visible with lookback"
    assert old.run_id not in run_ids_with, "old run should be filtered out by lookback"

    # With limit_lookback=False, should see both runs
    _, runs_no_lookback = store.query(job_id="job", limit_lookback=False)
    run_ids_no = {r.run_id for r in runs_no_lookback}
    assert recent.run_id in run_ids_no, "recent run should be visible"
    assert old.run_id in run_ids_no, "old run should be visible without lookback filter"

    # Test with since parameter and limit_lookback=True
    # since should be combined with lookback using max()
    since_old = now - 1.5 * lookback  # older than lookback, so lookback wins
    _, runs_since_old = store.query(job_id="job", since=since_old, limit_lookback=True)
    run_ids_since_old = {r.run_id for r in runs_since_old}
    assert recent.run_id in run_ids_since_old
    assert old.run_id not in run_ids_since_old, "lookback should be more restrictive than since"

    # since more restrictive than lookback
    since_recent = now - 0.5 * lookback  # newer than lookback, so since wins
    _, runs_since_recent = store.query(job_id="job", since=since_recent, limit_lookback=True)
    run_ids_since_recent = {r.run_id for r in runs_since_recent}
    assert recent.run_id in run_ids_since_recent
    assert old.run_id not in run_ids_since_recent

    # With limit_lookback=False and since, only since is applied
    _, runs_since_no_lookback = store.query(job_id="job", since=since_old, limit_lookback=False)
    run_ids_since_no = {r.run_id for r in runs_since_no_lookback}
    assert recent.run_id in run_ids_since_no
    assert old.run_id not in run_ids_since_no, "since filter alone should exclude old run"

    # count_runs defaults to limit_lookback=True (matches query default)
    count_with_lookback = store.count_runs(job_id="job")
    assert count_with_lookback == 1, "count_runs should respect lookback by default"

    # Conditions should explicitly pass limit_lookback=False
    count_all = store.count_runs(job_id="job", limit_lookback=False)
    assert count_all == 2, "count_runs with limit_lookback=False should see all runs"


def test_lookback_window_follows_now(tmp_path, monkeypatch):
    """The lookback window is measured back from the current time, not from store creation."""
    store = _make_store(tmp_path, lookback=100)
    run = _persist_run(store, "job")
    store._RunStore__summary_db.upsert(run)

    def visible():
        return (
            {r.run_id for r in store.query(job_id="job")[1]},
            {r.run_id for r in store.query_page(job_id="job", limit=10)[0]},
            store.count_runs(job_id="job"),
            sum(map(len, store.summaries())),
        )

    assert visible() == ({run.run_id}, {run.run_id}, 1, 1)
    # same store a while later, the run has aged out of the window
    monkeypatch.setattr("apsis.runs.now", lambda: run.timestamp + 200)
    assert visible() == (set(), set(), 0, 0)


def test_lookback_keeps_expected_runs(tmp_path, monkeypatch):
    """Every run query keeps an expected run once it's older than the lookback."""
    store = _make_store(tmp_path, lookback=100)
    run = Run(Instance("job", {}), expected=True)
    _schedule(store, run)
    monkeypatch.setattr("apsis.runs.now", lambda: run.timestamp + 200)

    assert [r.run_id for r in store.query(job_id="job")[1]] == [run.run_id]
    assert [r.run_id for r in store.query_page(job_id="job", limit=10)[0]] == [run.run_id]
    assert store.count_runs(job_id="job") == 1
    assert sum(map(len, store.summaries())) == 1


def summary_ids(pages: Iterable[list[str]]) -> list[str]:
    return [ujson.loads(s)["run_summary"]["run_id"] for page in pages for s in page]


def test_summaries_concurrent_transition(tmp_path, monkeypatch):
    """summaries() keeps going when an expected run transitions between its pages."""
    monkeypatch.setattr(apsis.runs, "SUMMARY_PAGE_SIZE", 1)
    monkeypatch.setattr(apsis.sqlite, "SUMMARY_PAGE_SIZE", 1)
    store = _make_store(tmp_path)

    run_a = Run(Instance("job", {"n": "0"}), expected=True)
    _schedule(store, run_a)
    run_b = Run(Instance("job", {"n": "1"}), expected=True)
    _schedule(store, run_b)

    it = store.summaries()
    first = next(it)

    # transition the run on the next page out of expected
    _transition(store, run_b if run_a.run_id in summary_ids([first]) else run_a, State.waiting)

    # consuming the rest must not raise "dictionary changed size during iteration"
    assert set(summary_ids([first, *it])) == {run_a.run_id, run_b.run_id}


def test_summaries_persisted_transition(tmp_path, monkeypatch):
    """summaries() keeps going when a persisted run moves past its cursor."""
    monkeypatch.setattr(apsis.runs, "SUMMARY_PAGE_SIZE", 1)
    monkeypatch.setattr(apsis.sqlite, "SUMMARY_PAGE_SIZE", 1)
    store = _make_store(tmp_path)
    run_ids = [_make_active(store) for _ in range(3)]

    it = store.summaries()
    first = next(it)
    assert summary_ids([first]) == [run_ids[2]]

    # the oldest run gets the newest timestamp, so it moves above the cursor
    _transition(store, store.get(run_ids[0])[1], State.starting)

    # live updates carry the moved run, and the rest come through once each
    assert summary_ids([first, *it]) == [run_ids[2], run_ids[1]]


def test_newest_unexpected_run_of_an_instance(tmp_path: Path) -> None:
    store = _make_store(tmp_path)
    inst = Instance("job", {"a": "1"})
    busy = {State.running}
    _schedule(store, Run(inst, expected=True))
    assert store.get_newest_unexpected(inst, busy=busy) is None

    _persist_run(store, "job", {"a": "1"})
    # like one a person scheduled for later
    later = Run(inst)
    _schedule(store, later)
    # newer and busy runs that aren't of the instance, and a newer expected one
    _persist_run(store, "job", {"a": "2"}, state=State.running)
    _persist_run(store, "job", {"a": "1", "b": "1"}, state=State.running)
    _persist_run(store, "other", {"a": "1"}, state=State.running)
    _schedule(store, Run(inst, expected=True))

    assert store.get_newest_unexpected(inst, busy=busy) == later
    # an older busy run of the instance is enough to get none
    assert store.get_newest_unexpected(inst, busy={State.success}) is None


def test_run_log_insert_is_committed(tmp_path: Path) -> None:
    SqliteDB.create(tmp_path / "apsis.db")
    SqliteDB.open(tmp_path / "apsis.db").run_log_db.insert("r1", ora.now(), "started")

    with sqlite3.connect(tmp_path / "apsis.db") as conn:
        assert conn.execute("SELECT message FROM run_history").fetchall() == [("started",)]


def test_failed_run_log_insert_ends_its_transaction(tmp_path: Path) -> None:
    path = tmp_path / "apsis.db"
    SqliteDB.create(path)
    db = SqliteDB.open(path, timeout=0.1)
    con = db.conn
    other = sqlite3.connect(path, isolation_level=None)

    # another connection holds the write lock past the timeout
    other.execute("BEGIN IMMEDIATE")
    with pytest.raises(sqlite3.OperationalError):
        db.run_log_db.insert("r1", ora.now(), "started")

    assert not con.in_transaction


def test_batch_starts_leave_out_archived_runs(tmp_path: Path) -> None:
    path = tmp_path / "apsis.db"
    SqliteDB.create(path)
    db = SqliteDB.open(path)
    store = RunStore(db, lookback=None)
    kept, archived = Run(Instance("job", {})), Run(Instance("job", {}))
    for run in (kept, archived):
        run.meta["rerun_batch"] = {"time": str(ora.now())}
        store.add(run)
    db.archive(tmp_path / "archive.db", [archived.run_id])

    # a page of one is still filled past the newer archived batch
    assert summary_ids([store.batch_start_summaries(10**9, 1)]) == [kept.run_id]


def test_upsert_durability(tmp_path):
    SqliteDB.create(path=tmp_path / "apsis.db")
    db = SqliteDB.open(tmp_path / "apsis.db")
    store = RunStore(db, lookback=None)

    now = ora.now()

    # scheduled an expected run run ie created from a schedule
    run = Run(Instance("job", {"x": "1"}), expected=True)
    store.add(run)
    run._transition(now, State.scheduled)
    store.update(run, now)
    assert [r.run_id for r in store.query(job_id="job")[1]] == [run.run_id]

    # fail the DB write on the scheduled -> waiting transition, which sets expected=False and evicts the run from the
    # set of expected runs
    def failing_update(*_: object, **__: object) -> None:
        raise RuntimeError("simulated DB write failure")

    db.run_db.upsert = failing_update

    run.expected = False
    run._transition(now, State.waiting)
    with pytest.raises(RuntimeError):
        store.update(run, now)

    # the upsert failed, so the run must still be retrievable
    assert [r.run_id for r in store.query(job_id="job")[1]] == [run.run_id], (
        "run lost after run_db upsert failure"
    )


def test_get_ends_the_transaction_of_a_failed_write(tmp_path: Path) -> None:
    path = tmp_path / "apsis.db"
    SqliteDB.create(path)
    store = RunStore(SqliteDB.open(path, timeout=0.1), lookback=None)
    run = Run(Instance("job", {}))
    store.add(run)
    other = sqlite3.connect(path, isolation_level=None)

    # another connection holds the write lock past the timeout
    other.execute("BEGIN IMMEDIATE")
    with pytest.raises(sqlite3.OperationalError):
        store.update(run, ora.now())
    other.execute("ROLLBACK")
    store.get(run.run_id)

    ((busy, _, _),) = other.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchall()
    assert not busy
    # this write fails if apsis still reads from before the other commit
    other.execute("UPDATE clock SET time = 1")
    store.update(run, ora.now())


def test_active_run_is_singleton_across_get(tmp_path):
    """
    An active run must have a single in-memory identity.

    Every path that resolves an active run (get, query, subsequent get after
    a transition, subsequent get after eviction from expected) must return
    the same Python object.  This is what protects API handlers and
    _process_updates from mutating disjoint copies (see PR #538, findings
    2/5).
    """
    store = _make_store(tmp_path)
    run = Run(Instance("job", {}), expected=True)
    _schedule(store, run)

    # transition into an active state; run is now persisted and mirrored.
    _transition(store, run, State.waiting)

    # every get() during the active period returns the same object.
    _, g1 = store.get(run.run_id)
    _, g2 = store.get(run.run_id)
    assert g1 is g2 is run

    # a transition within the active set keeps identity.
    _transition(store, run, State.starting)
    _, g3 = store.get(run.run_id)
    assert g3 is run

    # transition to a finished state evicts the run; subsequent get() must
    # deserialize a fresh copy from the DB (not the mirror), since the
    # in-memory identity is no longer needed.
    _transition(store, run, State.error, force=True)
    _, g_after = store.get(run.run_id)
    assert g_after is not run
    assert g_after.run_id == run.run_id
    assert g_after.state == State.error


def test_active_run_singleton_survives_db_backing(tmp_path):
    """
    A run loaded from SQLite (not created via add()) still gets mirrored
    on first get(), so subsequent get()s return the same object.  This
    covers the restore-window race: an API call for an active run whose
    DB row exists but that restore has not yet attach()-ed.
    """
    db_path = tmp_path / "apsis.db"
    SqliteDB.create(path=db_path)
    db = SqliteDB.open(db_path)

    # persist an active-state run directly, bypassing the store.
    run = Run(Instance("job", {}), expected=False)
    run.run_id = db.next_run_id_db.get_next_run_id()
    run.timestamp = ora.now()
    run.state = State.running
    run.times = {State.running.name: run.timestamp}
    run.meta = {}
    db.run_db.upsert(run)

    store = RunStore(db, lookback=None)

    # first get() has to deserialize from SQLite.
    _, g1 = store.get(run.run_id)
    assert g1.run_id == run.run_id
    assert g1.state == State.running

    # every subsequent get() returns that same object.
    _, g2 = store.get(run.run_id)
    _, g3 = store.get(run.run_id)
    assert g1 is g2 is g3


def test_active_run_singleton_via_attach(tmp_path):
    """
    attach() installs a Run as the authoritative in-memory object for its
    run_id.  restore() uses this to hand the same object to _wait_loop /
    __reconnect and to any API request that lands during the restore window.
    """
    db_path = tmp_path / "apsis.db"
    SqliteDB.create(path=db_path)
    db = SqliteDB.open(db_path)

    run = Run(Instance("job", {}), expected=False)
    run.run_id = db.next_run_id_db.get_next_run_id()
    run.timestamp = ora.now()
    run.state = State.waiting
    run.times = {State.waiting.name: run.timestamp}
    run.meta = {}
    db.run_db.upsert(run)

    store = RunStore(db, lookback=None)
    store.attach(run)

    _, g = store.get(run.run_id)
    assert g is run

    # attach() rejects non-active states.
    finished = Run(Instance("job", {}), expected=False)
    finished.run_id = db.next_run_id_db.get_next_run_id()
    finished.timestamp = ora.now()
    finished.state = State.success
    with pytest.raises(AssertionError):
        store.attach(finished)


# --- paged querying ---------------------------------------------------------------


def _rowid(run_id):
    return int(run_id[1:])


def _persist_run(store, job_id, args=None, state=State.success, timestamp=None):
    """Insert a finished run straight into the DB (not the in-memory maps)."""
    db = store._RunStore__run_db
    run = Run(Instance(job_id, args or {}), expected=False)
    run.run_id = store._RunStore__next_run_id_db.get_next_run_id()
    run.timestamp = ora.now() if timestamp is None else timestamp
    run.state = state
    run.times = {state.name: run.timestamp}
    run.meta = {}
    db.upsert(run)
    return run


def _make_active(store, job_id="job"):
    """A run mirrored in memory AND persisted in the DB (an ACTIVE_STATES run)."""
    run = Run(Instance(job_id, {}), expected=True)
    _schedule(store, run)
    _transition(store, run, State.waiting)
    return run.run_id


def _page(store, limit, **kwargs):
    """One page, as the API does it: a single on-loop query_page call."""
    return store.query_page(limit=limit, **kwargs)


def _scroll(store, limit, start_cursor=None, **kwargs):
    """Walk all pages from an optional starting cursor, return run_ids in order."""
    seen = []
    cursor = start_cursor
    while True:
        page, nxt = _page(store, limit, cursor=cursor, **kwargs)
        assert len(page) <= limit
        seen.extend(r.run_id for r in page)
        if nxt is None:
            break
        assert cursor is None or _rowid(nxt) < _rowid(cursor)  # cursor must advance
        cursor = nxt
    return seen


# layouts oldest -> newest of "active" (mirror + db) or "db" (db only) rows, plus
# a page size.  each exercises a distinct adversarial merge shape.
_MERGE_LAYOUTS = [
    ("lone_mirrored_run", ["active"], 10),
    ("newest_window_all_active", ["db", "db", "active", "active", "active"], 2),
    ("active_below_newer_db", ["active", "db", "db", "db", "db"], 2),
]


@pytest.mark.parametrize("label, layout, limit", _MERGE_LAYOUTS, ids=[m[0] for m in _MERGE_LAYOUTS])
def test_paged_merge_dedups_and_orders(tmp_path, label, layout, limit):
    """Memory and DB rows merge into one complete, deduped scroll, newest first."""
    store = _make_store(tmp_path)
    ids = [
        _make_active(store) if kind == "active" else _persist_run(store, "job").run_id
        for kind in layout
    ]
    expected = sorted(ids, key=_rowid, reverse=True)

    assert _scroll(store, limit, job_id="job") == expected


def test_paged_stable_when_expected_run_persists_mid_scroll(tmp_path):
    """Persisting an expected run between pages doesn't skip or duplicate it."""
    store = _make_store(tmp_path)
    persisted = [_persist_run(store, "job").run_id for _ in range(5)]
    expected = [Run(Instance("job", {}), expected=True) for _ in range(5)]
    for r in expected:
        _schedule(store, r)
    all_ids = set(persisted) | {r.run_id for r in expected}

    page1, nxt = _page(store, 4, job_id="job")
    # transition a run below the page one cursor into the DB mirror, its rowid holds
    _transition(store, expected[0], State.waiting)
    seen = [r.run_id for r in page1] + _scroll(store, 4, start_cursor=nxt, job_id="job")

    assert len(seen) == len(set(seen))
    assert set(seen) == all_ids


def test_paged_applies_lookback_on_every_page(tmp_path):
    """Runs older than the lookback window never appear on any page, not just page one."""
    min_ts = ora.now() - 3600
    store = _make_store(tmp_path, lookback=3600)
    # interleave fresh and too-old runs so old rows land below the first cursor
    # and between later fresh matches, not all bunched above page one
    fresh = set()
    for _ in range(6):
        fresh.add(_persist_run(store, "job", timestamp=ora.now()).run_id)
        _persist_run(store, "job", timestamp=min_ts - 100)  # too old

    seen = _scroll(store, 2, job_id="job")
    assert set(seen) == fresh
    assert len(seen) == len(set(seen))


def test_paged_bounds_many_in_memory_runs(tmp_path):
    # many in-memory runs and a small page, the limit+1 bound must not drop or
    # dup a run so the scroll still returns every run newest first
    store = _make_store(tmp_path)
    ids = []
    for _ in range(10):
        run = Run(Instance("job", {}), expected=True)
        _schedule(store, run)
        ids.append(run.run_id)
    expected = sorted(ids, key=_rowid, reverse=True)

    assert _scroll(store, 3, job_id="job") == expected


def test_run_number_validation():
    from apsis.runs import run_number

    assert run_number("r1") == 1
    assert run_number("r12345") == 12345
    for bad in ("r-5", "rabc", "r", "", "x1", "1", None, 5, "r1.0", "r 1"):
        with pytest.raises(ValueError):
            run_number(bad)


# --- schedule time span --------------------------------------------------------

T1 = "2026-01-01T00:00:00Z"
T2 = "2026-01-05T09:00:00Z"
T3 = "2026-01-10T00:00:00Z"


def _schedule_at(store, run, time):
    """schedule an expected in-memory run with nominal time `time`, as Apsis.schedule() does"""
    store.add(run)
    _transition(store, run, State.scheduled, times={"schedule": ora.Time(time)})
    return run


def _persist_at(store, schedule, *, args=None, timestamp=None):
    run = _persist_run(store, "job", args, timestamp=timestamp)
    run.times["schedule"] = ora.Time(schedule)
    store._RunStore__run_db.upsert(run)
    return run


def _query_ids(store, **kw):
    return {r.run_id for r in store.query_page(limit=100, **kw)[0]}


def test_run_store_schedule_span_in_memory(tmp_path):
    """bounds filter expected in-memory runs: inclusive lower, exclusive upper, missing excluded, strings ok"""
    store = _make_store(tmp_path)
    r1 = _schedule_at(store, Run(Instance("job", {"n": "1"}), expected=True), T1)
    r2 = _schedule_at(store, Run(Instance("job", {"n": "2"}), expected=True), T2)
    r3 = _schedule_at(store, Run(Instance("job", {"n": "3"}), expected=True), T3)
    r_none = Run(Instance("job", {"n": "x"}), expected=True)
    _schedule(store, r_none)  # no schedule time

    assert _query_ids(store, schedule_since=ora.Time(T2)) == {r2.run_id, r3.run_id}
    assert _query_ids(store, schedule_until=ora.Time(T2)) == {r1.run_id}
    assert _query_ids(store, schedule_since=T2, schedule_until=T3) == {r2.run_id}  # strings
    assert r_none.run_id in _query_ids(store)


def test_run_store_schedule_span_paged_mixed_storage(tmp_path):
    """Memory/DB exclusions survive later cursors; an active mirrored run appears once."""
    store = _make_store(tmp_path)
    since = ora.Time("2026-01-05T00:00:00Z")
    until = ora.Time("2026-01-06T00:00:00Z")

    def mem(n, t):
        return _schedule_at(store, Run(Instance("job", {"n": n}), expected=True), t)

    expected = []  # creation order by rowid
    expected.append(_persist_at(store, "2026-01-05T01:00:00Z", args={"n": "d0"}).run_id)
    mem("m1", "2026-01-04T00:00:00Z")  # expected, below lower
    expected.append(mem("m2", "2026-01-05T02:00:00Z").run_id)  # expected, in span
    _persist_at(store, "2026-01-06T12:00:00Z", args={"n": "d3"})  # db, above upper
    _schedule(store, Run(Instance("job", {"n": "m4"}), expected=True))  # expected, no time
    _persist_run(store, "job", {"n": "no-time"})  # DB, no time
    expected.append(_persist_at(store, "2026-01-05T03:00:00Z", args={"n": "d5"}).run_id)
    mem("m6", "2026-01-06T00:00:00Z")  # expected, at upper bound so excluded
    _persist_at(store, "2026-01-04T12:00:00Z", args={"n": "d7"})  # db, below lower
    active = mem("act", "2026-01-05T04:00:00Z")  # will become active: mem + db
    for state in (State.waiting, State.starting, State.running):
        _transition(store, active, state)
    expected.append(active.run_id)
    expected.append(mem("m9", "2026-01-05T05:00:00Z").run_id)  # expected, in span

    want = sorted(expected, key=_rowid, reverse=True)
    span = dict(job_id="job", schedule_since=since, schedule_until=until)

    assert _scroll(store, 2, **span) == want


def test_run_store_schedule_span_respects_lookback(tmp_path):
    """the span does not bypass the last-update lookback"""
    store = _make_store(tmp_path, lookback=100)
    _persist_at(store, T2, args={"n": "old"}, timestamp=ora.now() - 10000)
    new = _persist_at(store, T2, args={"n": "new"})

    assert _query_ids(store, schedule_since=ora.Time(T1)) == {new.run_id}
