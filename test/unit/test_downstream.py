"""
Tests the downstream tree of a run and which of it a rerun includes.
"""

import asyncio
from collections import Counter
from pathlib import Path
from typing import Any

from ora import Time, now
import pytest

import apsis.downstream
from apsis.cond.dependency import Dependency
from apsis.downstream import CHOICES, LeftOut, Node, get_left_out, get_tree
from apsis.jobs import InMemoryJobs, Job, Jobs
from apsis.runs import Instance, Run, RunStore
from apsis.sqlite import SqliteDB
from apsis.states import State

# -------------------------------------------------------------------------------


def _inst(job_id: str, **args: str) -> Instance:
    return Instance(job_id, args)


def _node(
    job_id: str, *states: str, parents: tuple[str, ...] = ("root",), rerun: str = "not-succeeded"
) -> Node:
    runs = []
    for state in states:
        run = Run(_inst(job_id))
        run.state = State[state]
        runs.append(run)
    return Node(_inst(job_id), runs, rerun, parents=[_inst(p) for p in parents])


def _needs(job_id: str) -> LeftOut:
    return LeftOut("needs-parent", _inst(job_id))


def _left_out(nodes: list[Node], choice: str, excluded: tuple[str, ...] = ()) -> dict:
    left_out = get_left_out(nodes, choice, {_inst(j) for j in excluded})
    return {i.job_id: l for i, l in left_out.items()}


def test_rules_for_instances_that_did_not_succeed():
    nodes = [
        _node("root", "failure", parents=()),
        _node("failed", "failure"),
        _node("done", "success"),
        _node("after_done", "error", parents=("done",)),
        _node("retried", "success", "failure"),
        _node("busy", "failure", "running"),
        _node("after_busy", "error", parents=("busy",)),
        _node("dropped", "failure"),
        _node("after_dropped", "skipped", parents=("dropped",)),
        _node("never", "failure", rerun="never"),
        _node("after_never", "error", parents=("never",)),
        _node("after_after_never", "error", parents=("after_never",)),
    ]
    expected = {
        "done": LeftOut("succeeded"),
        "retried": LeftOut("succeeded"),
        "busy": LeftOut("in-flight"),
        "dropped": LeftOut("excluded"),
        "after_dropped": _needs("dropped"),
        "never": LeftOut("never"),
        "after_never": _needs("never"),
        "after_after_never": _needs("after_never"),
    }
    # the root is rerun even if named in the exclusions
    for choice in CHOICES:
        assert _left_out(nodes, choice, ("root", "dropped")) == expected


def test_rules_for_instances_that_succeeded():
    nodes = [
        _node("root", "success", parents=()),
        _node("safe", "success", rerun="always"),
        _node("under_safe", "success", parents=("safe",), rerun="always"),
        _node("plain", "success"),
        _node("under_plain", "success", parents=("root", "plain"), rerun="always"),
        _node("failed_under_plain", "failure", parents=("plain",)),
        _node("busy", "running"),
        _node("under_busy", "success", parents=("busy",), rerun="always"),
        _node("dropped", "success", rerun="always"),
        _node("never", "success", rerun="never"),
    ]
    not_succeeded = _left_out(nodes, "not-succeeded", ("dropped",))
    always = _left_out(nodes, "always", ("dropped",))
    assert always == {
        "plain": LeftOut("succeeded"),
        "under_plain": _needs("plain"),
        "busy": LeftOut("in-flight"),
        "under_busy": _needs("busy"),
        "dropped": LeftOut("excluded"),
        "never": LeftOut("never"),
    }
    assert set(not_succeeded) == {n.inst.job_id for n in nodes[1:]} - {"failed_under_plain"}
    assert set(always) <= set(not_succeeded)


def test_parent_later_in_walk_order():
    def nodes(rerun: str) -> list[Node]:
        return [
            _node("root", "failure", parents=()),
            _node("a", "failure", parents=("root", "b")),
            _node("b", "failure", parents=("a",), rerun=rerun),
        ]

    assert _left_out(nodes("never"), "not-succeeded") == {"a": _needs("b"), "b": LeftOut("never")}
    # a cycle on its own leaves nothing out
    assert _left_out(nodes("always"), "not-succeeded") == {}


def test_state_reason_of_a_success_followed_by_a_failure():
    node = _node("job", "success", "failure")
    node.runs[-1].meta["state_reason"] = "broke"

    assert node.to_jso()["state_reason"] is None


# -------------------------------------------------------------------------------


class Store:
    """
    A run store and the jobs that have runs in it.
    """

    def __init__(self, path: Path, deps: dict[str, str], *, lookback: float | None = None) -> None:
        """
        :param deps:
          Job ID to the ID of the job it depends on.
        """
        SqliteDB.create(path)
        db = SqliteDB.open(path)
        self.run_store = RunStore(db, lookback=lookback)
        jobs = [Job(j, ["date"], conds=[Dependency(d)]) for j, d in deps.items()]
        self.jobs = Jobs(InMemoryJobs(jobs), db.job_db)
        self.deps = deps
        self.time = now()

    def add(
        self,
        job_id: str,
        date: str | None = "today",
        *,
        state: str = "failure",
        after: float | None = 0,
        dep_date: str | None = None,
        touched: float | None = None,
    ) -> Run:
        """Adds a run scheduled `after` seconds after `self.time`, or with no schedule time."""
        args = {} if date is None else {"date": date}
        run = Run(Instance(job_id, args))
        if job_id in self.deps:
            dep_args = args if dep_date is None else {"date": dep_date}
            run.conds = [Dependency(self.deps[job_id], dep_args)]
        if after is not None:
            run.times["schedule"] = self.time + after
        self.run_store.add(run)
        run.state = State[state]
        if touched is not None:
            run.timestamp = self.time + touched
        self.run_store.update(run, now())
        return run

    async def tree(self, run: Run, cfg: dict | None = None) -> apsis.downstream.Tree:
        return await get_tree(self.run_store, self.jobs, cfg or {}, run)


@pytest.mark.asyncio
async def test_tree_runs_in_schedule_window(tmp_path: Path) -> None:
    # the root's job is gone but the jobs that depend on it aren't
    store = Store(tmp_path / "apsis.db", {"child": "root", "grandchild": "child"})
    store.time = Time("2026-06-01T12:00:00Z")
    root = store.add("root")
    store.add("child")
    store.add("child", "other")
    store.add("grandchild", "early", after=-3601, dep_date="today")
    store.add("grandchild", "late", after=7201, dep_date="today")
    store.add("grandchild", "first", after=-3599, dep_date="today")
    store.add("grandchild", "last", after=7199, dep_date="today")

    cfg = {"rerun": {"downstream": {"window_before": 3600, "window_after": 7200}}}
    tree = await store.tree(root, cfg)

    assert [n.inst for n in tree.nodes] == [
        _inst("root", date="today"),
        _inst("child", date="today"),
        _inst("grandchild", date="first"),
        _inst("grandchild", date="last"),
    ]
    assert tree.nodes[0].rerun is None
    assert not tree.truncated


@pytest.mark.asyncio
async def test_tree_stops_at_a_cycle_through_the_root(tmp_path: Path) -> None:
    store = Store(tmp_path / "apsis.db", {"root": "child", "child": "root"})
    root = store.add("root")
    store.add("child")

    tree = await store.tree(root)

    assert [n.inst.job_id for n in tree.nodes] == ["root", "child"]
    assert tree.nodes[0].parents == []


@pytest.mark.asyncio
async def test_tree_reads_every_run(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # runs on several pages that are all older than the lookback
    monkeypatch.setattr(apsis.downstream, "PAGE_RUNS", 1)
    store = Store(tmp_path / "apsis.db", {"child": "root"}, lookback=0.001)
    root = store.add("root")
    runs = [store.add("child", state=s) for s in ("success", "failure", "error")]
    await asyncio.sleep(0.01)

    (_, child) = (await store.tree(root)).nodes

    assert [r.run_id for r in child.runs] == [r.run_id for r in runs]
    assert child.state == State.success


@pytest.mark.asyncio
async def test_tree_from_a_later_rerun_of_the_root(tmp_path: Path) -> None:
    store = Store(tmp_path / "apsis.db", {"child": "root"})
    store.add("root")
    store.add("child")
    day = 86400
    reruns = [store.add("root", after=days * day) for days in (2, 4)]

    trees = [await store.tree(r) for r in reruns]

    # the look back reaches the first run's dependents from the earlier rerun only
    assert [[n.inst.job_id for n in t.nodes] for t in trees] == [["root", "child"], ["root"]]


@pytest.mark.asyncio
async def test_tree_stops_reading_runs_before_the_window(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(apsis.downstream, "PAGE_RUNS", 2)
    store = Store(tmp_path / "apsis.db", {"child": "root"})
    day = 86400
    # neither job has params so every run of each is one instance
    for _ in range(20):
        store.add("root", None, after=-10 * day, touched=-10 * day)
        store.add("child", None, after=-10 * day, touched=-10 * day)
    ahead = store.add("child", None, after=-2.9 * day, touched=-4.8 * day)
    # before the window but newer runs this close to it don't end the read
    for _ in range(2):
        store.add("child", None, after=-4.5 * day, touched=-4.5 * day)
    root = store.add("root", None)

    reads = Counter()
    query_page = store.run_store.query_page

    def count_pages(**kwargs: Any) -> tuple[list[Run], str | None]:
        reads[kwargs["job_id"]] += 1
        return query_page(**kwargs)

    monkeypatch.setattr(store.run_store, "query_page", count_pages)
    tree = await store.tree(root, {"schedule": {"horizon": "2 days"}})

    assert [[r.run_id for r in n.runs] for n in tree.nodes] == [[root.run_id], [ahead.run_id]]
    assert reads == {"root": 1, "child": 2}


@pytest.mark.asyncio
async def test_tree_reads_past_a_backfill(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(apsis.downstream, "PAGE_RUNS", 2)
    store = Store(tmp_path / "apsis.db", {"child": "root"})
    root = store.add("root")
    run = store.add("child")
    # a page of newer runs scheduled long ago
    for _ in range(2):
        store.add("child", "past", after=-30 * 86400)

    (_, child) = (await store.tree(root)).nodes

    assert [r.run_id for r in child.runs] == [run.run_id]


@pytest.mark.asyncio
async def test_tree_root_holds_a_run_the_read_stops_before(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(apsis.downstream, "PAGE_RUNS", 1)
    store = Store(tmp_path / "apsis.db", {})
    # scheduled far ahead, so the newer run ends the read before reaching it
    ahead = store.add("root", state="scheduled", after=30 * 86400)
    store.add("root")

    (root,) = (await store.tree(ahead)).nodes

    assert [r.run_id for r in root.runs] == [ahead.run_id]


@pytest.mark.asyncio
async def test_tree_of_a_root_with_no_schedule_time(tmp_path: Path) -> None:
    store = Store(tmp_path / "apsis.db", {"child": "root"})
    root = store.add("root", after=None)
    store.add("child")

    tree = await store.tree(root)

    assert [n.inst.job_id for n in tree.nodes] == ["root", "child"]


@pytest.mark.asyncio
async def test_tree_yields_to_the_event_loop(tmp_path: Path) -> None:
    n_jobs = 20
    store = Store(tmp_path / "apsis.db", {f"job{i}": f"job{i - 1}" for i in range(1, n_jobs)})
    runs = [store.add(f"job{i}") for i in range(n_jobs)]

    ticks = 0

    async def ticker() -> None:
        nonlocal ticks
        while True:
            ticks += 1
            await asyncio.sleep(0)

    task = asyncio.create_task(ticker())
    tree = await store.tree(runs[0])
    task.cancel()

    assert len(tree.nodes) == n_jobs
    assert ticks >= n_jobs
