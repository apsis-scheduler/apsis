"""
Tests the downstream tree of a run and which of it a rerun includes.
"""

from collections.abc import Mapping
from pathlib import Path
from typing import Any

from ora import Time, now
import pytest

import apsis.downstream
from apsis.cond.dependency import Dependency
from apsis.downstream import (
    CHOICES,
    LeftOut,
    Node,
    get_left_out,
    get_lookups,
    get_tree,
)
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
        # the older run is the unfinished one
        _node("busy", "running", "failure"),
        _node("after_busy", "error", parents=("busy",)),
        _node("dropped", "failure"),
        _node("after_dropped", "skipped", parents=("dropped",)),
        _node("never", "failure", rerun="never"),
        _node("after_never", "error", parents=("never",)),
        _node("after_after_never", "error", parents=("after_never",)),
    ]
    expected = {
        "done": LeftOut("succeeded"),
        "busy": LeftOut("in-flight"),
        "dropped": LeftOut("excluded"),
        "after_dropped": _needs("dropped"),
        "never": LeftOut("never"),
        "after_never": _needs("never"),
        "after_after_never": _needs("after_never"),
    }
    # the root is rerun even if named in the exclusions
    assert _left_out(nodes, "not-succeeded", ("root", "dropped")) == expected


def test_rules_for_everything() -> None:
    nodes = [
        _node("root", "success", parents=()),
        _node("plain", "success"),
        _node("under_plain", "success", parents=("plain",)),
        _node("never", "success", rerun="never"),
        _node("under_never", "success", parents=("never",)),
        # one of its parents is rerun and one isn't
        _node("under_two", "success", parents=("plain", "never")),
        # only a succeeded instance needs a parent that succeeded
        _node("failed_under_never", "failure", parents=("never",)),
        _node("busy", "running"),
        _node("under_busy", "success", parents=("busy",)),
        _node("ping", "success", parents=("root", "pong")),
        _node("pong", "success", parents=("ping",)),
    ]

    assert _left_out(nodes, "everything") == {
        "never": LeftOut("never"),
        "under_never": _needs("never"),
        "under_two": _needs("never"),
        "busy": LeftOut("in-flight"),
        "under_busy": _needs("busy"),
        "ping": LeftOut("cycle"),
        "pong": LeftOut("cycle"),
    }


def test_rules_for_a_cycle_through_the_root() -> None:
    # the root depends on back, which is two levels under it
    nodes = [
        _node("root", "failure", parents=("back",)),
        _node("mid", "failure"),
        _node("beside", "failure"),
        _node("back", "failure", parents=("mid",)),
    ]

    for choice in CHOICES:
        assert _left_out(nodes, choice) == dict.fromkeys(("mid", "back"), LeftOut("cycle"))


@pytest.mark.parametrize(
    "conds, expected",
    [
        # a constant that can never bind to the parent
        ([Dependency("up", {"color": "blue"})], []),
        # conditions that don't count
        ([Dependency("other"), Dependency("{{ date }}", enabled=False)], []),
        # a constant that can't be parsed
        ([Dependency("up", {"color": "{# x"})], None),
    ],
)
def test_lookups(conds: list[Dependency], expected: list[dict[str, str]] | None) -> None:
    job = Job("down", ["date", "color", "old"], conds=conds)
    # the parent job no longer has the param old
    parent = _inst("up", date="d1", color="red", size="big", old="x")

    assert get_lookups(job, parent, {"date", "color", "size"}) == expected


# -------------------------------------------------------------------------------


class Store:
    """
    A run store and the jobs that have runs in it.
    """

    def __init__(
        self,
        path: Path,
        deps: Mapping[str, str | tuple[str, ...]],
        *,
        computed: tuple[str, ...] = (),
        params: Mapping[str, list[str]] = {},
    ) -> None:
        """
        :param deps:
          Job ID to the IDs of the jobs it depends on.
        :param computed:
          IDs of jobs that dependencies on compute the date.
        :param params:
          Job ID to its params, if not just the date.
        """
        SqliteDB.create(path)
        self.db = SqliteDB.open(path)
        self.run_store = RunStore(self.db, lookback=None)
        self.deps = {j: (d,) if isinstance(d, str) else d for j, d in deps.items()}
        template = {"date": "{{ get_calendar('all').before(date) }}"}
        jobs = [
            Job(
                j,
                params.get(j, ["date"]),
                conds=[Dependency(d, template if d in computed else {}) for d in ds],
            )
            for j, ds in self.deps.items()
        ]
        self.jobs = Jobs(InMemoryJobs(jobs), self.db.job_db)
        self.time = now()

    def add(
        self,
        job_id: str,
        date: str | None = "today",
        *,
        state: str = "failure",
        after: float | None = 0,
        dep_date: str | None = None,
        expected: bool = False,
        color: str | None = None,
    ) -> Run:
        """Adds a run scheduled `after` seconds after `self.time`, or with no schedule time."""
        args = {} if date is None else {"date": date}
        args |= {} if color is None else {"color": color}
        run = Run(Instance(job_id, args), expected=expected)
        if job_id in self.deps:
            dep_args = args if dep_date is None else {"date": dep_date}
            run.conds = [Dependency(d, dep_args) for d in self.deps[job_id]]
        if after is not None:
            run.times["schedule"] = self.time + after
        self.run_store.add(run)
        run.state = State[state]
        self.run_store.update(run, now())
        return run

    def record(self, monkeypatch: pytest.MonkeyPatch, name: str) -> list[dict[str, Any]]:
        """Returns a list that gets the arguments of each call of the run store's `name`."""
        calls = []
        func = getattr(self.run_store, name)

        def call(job_id: str | None = None, **kwargs: Any) -> Any:
            calls.append({"job_id": job_id} | kwargs)
            return func(job_id, **kwargs)

        monkeypatch.setattr(self.run_store, name, call)
        return calls

    async def tree(self, run: Run, cfg: dict | None = None) -> apsis.downstream.Tree:
        return await get_tree(self.run_store, self.jobs, cfg or {}, run)


@pytest.mark.asyncio
async def test_tree_runs_in_schedule_window(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # read one run at a time
    monkeypatch.setattr(apsis.downstream, "PAGE_RUNS", 1)
    # the root's job is gone but the jobs that depend on it aren't
    deps = {"child": "root", "grandchild": "child"}
    store = Store(tmp_path / "apsis.db", deps, computed=("child",))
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


@pytest.mark.asyncio
async def test_tree_lists_unmet_upstreams_outside_it(tmp_path: Path) -> None:
    deps = {"root": "gate", "child": ("root", "ready", "blocked", "busy", "absent")}
    store = Store(tmp_path / "apsis.db", deps)
    store.add("gate")
    # another instance of the upstream doesn't count
    store.add("gate", "other", state="success")
    store.add("ready", state="success")
    store.add("blocked")
    store.add("busy", state="running")
    root = store.add("root")
    # the root failed too but is in the tree
    store.add("child", state="scheduled", expected=True)

    jso = (await store.tree(root)).to_jso()

    args = {"date": "today"}
    assert jso["root"]["waits_on"] == [{"job_id": "gate", "args": args}]
    waits_on = [{"job_id": j, "args": args} for j in ("absent", "blocked")]
    assert [n["waits_on"] for n in jso["instances"]] == [waits_on]


@pytest.mark.asyncio
async def test_tree_root_holds_a_run_the_read_stops_before(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(apsis.downstream, "PAGE_RUNS", 1)
    # too many runs to look up by args
    monkeypatch.setattr(apsis.downstream, "MAX_LOOKUP_RUNS", 1)
    store = Store(tmp_path / "apsis.db", {})
    # scheduled far ahead, so the newer run ends the read before reaching it
    ahead = store.add("root", None, state="scheduled", after=30 * 86400)
    store.add("root", None)

    (root,) = (await store.tree(ahead)).nodes

    assert [r.run_id for r in root.runs] == [ahead.run_id]


@pytest.mark.asyncio
async def test_tree_is_the_same_by_args_and_by_window(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    deps = {"root": (), "child": "root", "other": "root", "join": ("child", "other")}
    store = Store(tmp_path / "apsis.db", deps)
    root = store.add("root")
    store.add("child", state="success")
    store.add("child")
    store.add("child", "tomorrow")
    # held in memory only
    store.add("child", state="scheduled", expected=True)
    store.add("other", state="running")
    store.add("join", state="error")

    pages = store.record(monkeypatch, "page_briefs")
    by_args = (await store.tree(root)).to_jso()
    assert pages == []

    # no index to look up args with
    monkeypatch.setattr(store.db.run_db, "has_window_indexes", False)
    by_window = (await store.tree(root)).to_jso()

    assert {p["job_id"] for p in pages} == set(deps)
    assert by_args == by_window
    assert [n["job_id"] for n in by_args["instances"]] == ["child", "other", "join"]


# the instance read by window is then looked up by all of its args
@pytest.mark.asyncio
async def test_tree_caps_partial_lookups_of_a_job(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    deps = {"root": (), "up": "root", "down": "up"}
    store = Store(
        tmp_path / "apsis.db", deps, computed=("root",), params={"down": ["date", "color"]}
    )
    root = store.add("root")
    dates = [f"d{i}" for i in range(51)]
    for date in dates:
        store.add("up", date, dep_date="today")
        store.add("down", date, color="red", dep_date=date)

    found = store.record(monkeypatch, "get_run_ids")
    read = store.record(monkeypatch, "page_briefs")
    tree = await store.tree(root)

    assert len(tree.nodes) == 1 + 2 * len(dates)
    assert [f["job_id"] for f in found].count("down") == 51
    assert [r["job_id"] for r in read].count("down") == 1
