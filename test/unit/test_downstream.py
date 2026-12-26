"""
Tests the downstream tree of a run and which of it a rerun includes.
"""

import asyncio
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any

from ora import Time, now
import pytest
import rich.console

import apsis.downstream
from apsis.cmdline import THEME, print_downstream
from apsis.cond import ConstantCondition
from apsis.cond.dependency import Dependency, PinnedDependency
from apsis.downstream import (
    CHOICES,
    LeftOut,
    Node,
    Tree,
    get_creation_order,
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


def test_creation_order() -> None:
    # join depends on parents at two depths
    nodes = [
        _node("root", "failure", parents=()),
        _node("join", "failure", parents=("root", "right")),
        _node("left", "failure"),
        _node("right", "failure", parents=("left",)),
    ]

    assert [n.inst.job_id for n in get_creation_order(nodes)] == ["root", "left", "right", "join"]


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
    for choice in ("not-succeeded", "always"):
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


def test_rules_for_everything() -> None:
    nodes = [
        _node("root", "success", parents=()),
        _node("plain", "success"),
        _node("under_plain", "success", parents=("plain",), rerun="always"),
        _node("never", "success", rerun="never"),
        _node("under_never", "success", parents=("never",)),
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
        "busy": LeftOut("in-flight"),
        "under_busy": _needs("busy"),
        "ping": LeftOut("cycle"),
        "pong": LeftOut("cycle"),
    }


def test_parent_later_in_walk_order():
    def nodes(rerun: str) -> list[Node]:
        return [
            _node("root", "failure", parents=()),
            _node("a", "failure", parents=("root", "b")),
            _node("b", "failure", rerun=rerun),
        ]

    assert _left_out(nodes("never"), "not-succeeded") == {"a": _needs("b"), "b": LeftOut("never")}
    # a later parent on its own leaves nothing out
    assert _left_out(nodes("always"), "not-succeeded") == {}

    chain = [
        _node("root", "failure", parents=()),
        _node("a", "failure", parents=("root", "c", "b")),
        _node("b", "failure", parents=("root", "c", "off")),
        _node("c", "failure", parents=("root", "off")),
        _node("off", "failure", rerun="never"),
    ]
    # b is reached before c is left out, and a is reached again after both are
    assert _left_out(chain, "not-succeeded") == {
        "a": _needs("c"),
        "b": _needs("off"),
        "c": _needs("off"),
        "off": LeftOut("never"),
    }


@pytest.mark.parametrize(
    "parents, cycle",
    [
        # ping and pong depend on each other
        ({"ping": ("root", "pong"), "pong": ("ping",)}, {"ping", "pong"}),
        # loop depends on itself
        ({"loop": ("root", "loop")}, {"loop"}),
        # under also depends on the root but waits on the cycle
        (
            {"ping": ("root", "pong"), "pong": ("ping",), "under": ("root", "pong")},
            {"ping", "pong", "under"},
        ),
        # beside shares only the root with the cycle
        ({"beside": ("root",), "ping": ("root", "pong"), "pong": ("ping",)}, {"ping", "pong"}),
    ],
)
def test_rules_for_cycles(parents: dict[str, tuple[str, ...]], cycle: set[str]) -> None:
    nodes = [_node("root", "failure", parents=())]
    nodes += [_node(j, "failure", parents=p) for j, p in parents.items()]

    for choice in CHOICES:
        assert _left_out(nodes, choice) == dict.fromkeys(cycle, LeftOut("cycle"))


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
    "states, expected, run_id",
    # a failure after a success or a run left new, or before a run only scheduled or left new
    [
        (["success", "failure"], False, "r1"),
        (["new", "failure"], False, "r1"),
        (["failure", "new"], False, "r0"),
        (["failure", "scheduled"], True, "r0"),
    ],
)
def test_deciding_run_in_jso(states: list[str], expected: bool, run_id: str) -> None:
    node = _node("job", *states)
    for i, run in enumerate(node.runs):
        run.run_id = f"r{i}"
        run.meta["state_reason"] = "broke" if run.state == State.failure else None
    node.runs[-1].expected = expected

    jso = node.to_jso()

    assert (jso["run_id"], jso["state"], jso["state_reason"]) == (run_id, "failure", "broke")


def test_print_downstream() -> None:
    nodes = [
        _node("root", "failure", parents=("back",)),
        _node("never", "failure", rerun="never"),
        _node("under", "error", parents=("never", "root")),
        _node("done", "success"),
        _node("back", "running"),
    ]
    for i, node in enumerate(nodes):
        node.runs[0].run_id = f"r{i}"
    nodes[2].runs[0].meta["state_reason"] = "timeout"
    con = rich.console.Console(theme=THEME, width=200, force_terminal=False)

    with con.capture() as capture:
        print_downstream(Tree(nodes).to_jso(), "not-succeeded", con)

    assert capture.get().splitlines() == [
        "[X] r0 root() failure  also depends on back()",
        "  [X] r1 never() failure  left out, rerun: never",
        "    [!] r2 under() error: timeout  left out, needs never(), which isn't being rerun"
        "  also depends on root()",
        "  [+] r3 done() success  left out, succeeded",
        "  [»] r4 back() running  left out, in flight",
        "0 of 4 downstream instances would be rerun with not-succeeded, 0 with always,"
        " 1 with everything",
    ]


# -------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "conds, expected",
    [
        # passed straight through, except params the job doesn't have
        ([Dependency("up")], [{"date": "d1", "color": "red"}]),
        # set by a template
        ([Dependency("up", {"date": "{{ date }}"})], [{"color": "red"}]),
        # a constant that matches, or one that can never bind to the parent
        ([Dependency("up", {"color": "red"})], [{"date": "d1"}]),
        ([Dependency("up", {"color": "blue"})], []),
        # one lookup per condition
        (
            [Dependency("up", {"date": "{{ date }}"}), Dependency("up", {"color": "red"})],
            [{"color": "red"}, {"date": "d1"}],
        ),
        # conditions that don't count
        ([Dependency("other"), Dependency("{{ date }}", enabled=False)], []),
        # no arg passed through
        ([Dependency("up", {"date": "{{ date }}", "color": "red"})], None),
        # a templated job id may be the parent job
        ([Dependency("{{ color }}", {"date": "{{ date }}"})], [{"color": "red"}]),
        ([Dependency("up"), Dependency("{{ x }}", {"date": "{{ date }}", "color": "red"})], None),
        # a constant that can't be parsed
        ([Dependency("up", {"color": "{# x"})], None),
    ],
)
def test_lookups(conds: list[Dependency], expected: list[dict[str, str]] | None) -> None:
    job = Job("down", ["date", "color", "old"], conds=conds)
    # the parent job no longer has the param old
    parent = _inst("up", date="d1", color="red", size="big", old="x")

    assert get_lookups(job, parent, {"date", "color", "size"}) == expected


def test_lookups_when_the_parent_job_is_gone() -> None:
    job = Job("down", ["date"], conds=[Dependency("up")])

    assert get_lookups(job, _inst("up", date="d1"), None) is None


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
        lookback: float | None = None,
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
        self.run_store = RunStore(self.db, lookback=lookback)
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
        touched: float | None = None,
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
        if touched is not None:
            run.timestamp = self.time + touched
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
async def test_tree_runs_in_schedule_window(tmp_path: Path) -> None:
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
async def test_print_every_parent_of_the_root(tmp_path: Path) -> None:
    deps = {"root": ("left", "right"), "left": "root", "right": "root"}
    store = Store(tmp_path / "apsis.db", deps)
    root = store.add("root")
    store.add("left")
    store.add("right")
    con = rich.console.Console(theme=THEME, force_terminal=False)

    with con.capture() as capture:
        print_downstream((await store.tree(root)).to_jso(), "always", con)

    first = capture.get().splitlines()[0]
    assert first.endswith("  also depends on left(date=today), right(date=today)")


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
    assert [n["waits_on"] for n in jso["instances"]] == [[{"job_id": "blocked", "args": args}]]


@pytest.mark.asyncio
async def test_tree_meets_an_upstream_by_the_states_it_accepts(tmp_path: Path) -> None:
    store = Store(tmp_path / "apsis.db", {})
    root = store.add("root")
    store.add("planned", state="failure")
    # held in memory only
    store.add("planned", state="scheduled", expected=True)
    store.add("broken", state="failure")
    store.add("fine", state="success")
    # a run left new is never going to run
    store.add("fine", state="new")
    states = {"planned": State.success, "broken": State.failure, "fine": State.failure}
    root.conds = [Dependency(j, root.inst.args, states=s) for j, s in states.items()]
    store.run_store.update(root, now())

    (node,) = (await store.tree(root)).nodes

    assert node.waits_on == [_inst("fine", date="today")]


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
    assert child.state == State.error


@pytest.mark.parametrize(
    "max_lookup_runs, listed, in_flight",
    [
        (10, ["old", "near", "newer"], True),
        # too many runs to look up by args
        (1, ["old", "near"], False),
    ],
)
@pytest.mark.asyncio
async def test_tree_looks_up_a_root_read_by_the_window(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    max_lookup_runs: int,
    listed: list[str],
    in_flight: bool,
) -> None:
    monkeypatch.setattr(apsis.downstream, "MAX_LOOKUP_RUNS", max_lookup_runs)
    # a job without params is read by the window
    store = Store(tmp_path / "apsis.db", {"root": ()}, params={"root": []})
    day = 86400
    runs = {
        "old": store.add("root", None, after=-30 * day),
        "near": store.add("root", None, after=-29 * day),
        "newer": store.add("root", None, state="waiting"),
    }

    (root,) = (await store.tree(runs["old"])).nodes

    assert [r.run_id for r in root.runs] == [runs[n].run_id for n in listed]
    assert root.in_flight == in_flight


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
    # scheduled long ago but newer runs this close to the window don't end the read
    for _ in range(2):
        store.add("child", None, after=-30 * day, touched=-4.5 * day)
    root = store.add("root", None)

    reads = store.record(monkeypatch, "page_briefs")
    tree = await store.tree(root, {"schedule": {"horizon": "2 days"}})

    assert [[r.run_id for r in n.runs] for n in tree.nodes] == [[root.run_id], [ahead.run_id]]
    assert [r["job_id"] for r in reads] == ["child"] * 2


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
async def test_tree_of_a_root_with_no_schedule_time(tmp_path: Path) -> None:
    store = Store(tmp_path / "apsis.db", {"child": "root"})
    root = store.add("root", after=None)
    store.add("child")

    tree = await store.tree(root)

    assert [n.inst.job_id for n in tree.nodes] == ["root", "child"]


@pytest.mark.asyncio
async def test_tree_yields_to_the_event_loop(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(apsis.downstream, "PAGE_RUNS", 1)
    n_jobs = 20
    deps = {"job0": ()} | {f"job{i}": f"job{i - 1}" for i in range(1, n_jobs)}
    # neither leaf has dependents so their walk steps read nothing
    leaves = ["leaf0", "leaf1"]
    deps |= {j: "job0" for j in leaves}
    # the jobs that depend on job0 are read by window
    store = Store(tmp_path / "apsis.db", deps, computed=("job0",))
    # two runs of each so there are two pages
    runs = [store.add(j) for j in [f"job{i}" for i in range(n_jobs)] + leaves for _ in range(2)]
    # a second instance for one window read to group
    store.add("leaf0", "other")

    ticks = 0
    calls, steps, groups = [], [], []

    def record(func: Callable, ticked: list[int]) -> Callable:
        def call(*args: Any, **kwargs: Any) -> Any:
            ticked.append(ticks)
            return func(*args, **kwargs)

        return call

    for name in ("get_run_ids", "get_briefs", "page_briefs"):
        monkeypatch.setattr(store.run_store, name, record(getattr(store.run_store, name), calls))
    monkeypatch.setattr(store.jobs, "get_dependents", record(store.jobs.get_dependents, steps))
    grouping = record(apsis.downstream.get_upstream, groups)
    monkeypatch.setattr(apsis.downstream, "get_upstream", grouping)

    async def ticker() -> None:
        nonlocal ticks
        while True:
            ticks += 1
            await asyncio.sleep(0)

    task = asyncio.create_task(ticker())
    tree = await store.tree(runs[0])
    task.cancel()

    assert len(tree.nodes) == n_jobs + len(leaves)
    assert ticks >= n_jobs
    # the loop runs between calls into the run store, between walk steps and between instances
    assert calls == sorted(set(calls))
    assert steps == sorted(set(steps))
    assert groups == sorted(set(groups))


@pytest.mark.parametrize(
    "runs, state, not_succeeded, always",
    [
        # state, days after the root, and whether held in memory only
        ([("scheduled", 0, True)], "scheduled", "in-flight", "in-flight"),
        ([("failure", 0, False), ("scheduled", 0, True)], "failure", None, None),
        ([("success", 0, False), ("scheduled", 0, True)], "success", "succeeded", None),
        # scheduled by a person or a retry
        ([("failure", 0, False), ("scheduled", 0, False)], "scheduled", "in-flight", "in-flight"),
        # the failure is outside the window so isn't one of the instance's runs
        ([("failure", -30, False), ("scheduled", 0, True)], "scheduled", "in-flight", "in-flight"),
    ],
)
@pytest.mark.asyncio
async def test_tree_judges_an_instance_with_a_scheduled_run(
    tmp_path: Path,
    runs: list[tuple[str, int, bool]],
    state: str,
    not_succeeded: str | None,
    always: str | None,
) -> None:
    store = Store(tmp_path / "apsis.db", {"root": (), "b": "root", "c": "b"})
    root = store.add("root")
    added = [(store.add("b", state=s, after=d * 86400, expected=e), d) for s, d, e in runs]
    store.add("c", state="error")

    tree = await store.tree(root, {"rerun": {"job_default": "always"}})

    assert [n.inst.job_id for n in tree.nodes] == ["root", "b", "c"]
    b = tree.nodes[1]
    assert [r.run_id for r in b.runs] == [r.run_id for r, days in added if days == 0]
    assert b.state == State[state]
    for choice, reason in zip(("not-succeeded", "always"), (not_succeeded, always), strict=True):
        expected = {} if reason is None else {b.inst: LeftOut(reason)}
        assert get_left_out(tree.nodes, choice) == expected


@pytest.mark.asyncio
async def test_tree_reads_the_expected_runs_of_one_job_at_a_time(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    deps = {"root": (), "child": "root", "grandchild": "child"}
    # child is read by window and grandchild by args
    store = Store(tmp_path / "apsis.db", deps, computed=("root",))
    root = store.add("root")
    store.add("child")
    store.add("grandchild")

    reads = store.record(monkeypatch, "get_expected_runs")
    await store.tree(root)

    assert {r["job_id"] for r in reads} == set(deps)


@pytest.mark.asyncio
async def test_brief_has_the_fields_of_the_run(tmp_path: Path) -> None:
    store = Store(tmp_path / "apsis.db", {"root": ()})
    root = store.add("root")
    child = store.add("child", state="error")
    pinned = PinnedDependency("root", child.inst.args, run_id=root.run_id)
    child.conds = [ConstantCondition(True), pinned]
    child.meta["state_reason"] = "boom"
    store.run_store.update(child, now())

    child = store.db.run_db.get(child.run_id)
    (brief,) = store.run_store.get_briefs([child.run_id])

    (paged,) = store.run_store.page_briefs("child", cursor=None, limit=1)
    assert paged.run_id == brief.run_id
    for name in ("run_id", "inst", "timestamp", "state", "expected"):
        assert getattr(brief, name) == getattr(child, name)
    assert brief.times == {"schedule": child.times["schedule"]}
    assert brief.meta == {"state_reason": "boom"}
    assert brief.upstream == {Instance("root", child.inst.args)}


@pytest.mark.asyncio
async def test_tree_drops_runs_before_the_window_if_any_are_later(tmp_path: Path) -> None:
    deps = {"root": (), "child": "root", "moved": "root"}
    store = Store(tmp_path / "apsis.db", deps)
    old = -30 * 86400
    store.add("root", state="success", after=old)
    root = store.add("root")
    store.add("child", state="success", after=old)
    run = store.add("child")
    # only an old run of it depends on this root
    store.add("moved", after=old)
    store.add("moved", dep_date="other")

    tree = await store.tree(root)

    assert [[r.run_id for r in n.runs] for n in tree.nodes] == [[root.run_id], [run.run_id]]
    assert tree.nodes[1].state == State.failure


@pytest.mark.asyncio
async def test_tree_keeps_a_busy_run_before_the_window(tmp_path: Path) -> None:
    store = Store(tmp_path / "apsis.db", {"root": (), "child": "root"})
    root = store.add("root")
    store.add("child", state="waiting", after=-4 * 86400)
    store.add("child", state="success")

    tree = await store.tree(root)

    (_, child) = tree.nodes
    assert get_left_out(tree.nodes, "everything") == {child.inst: LeftOut("in-flight")}


# found by args or by window
@pytest.mark.parametrize("computed", [(), ("root",)])
@pytest.mark.parametrize("state", ["success", "failure"])
@pytest.mark.asyncio
async def test_tree_judges_an_instance_by_a_rerun_after_the_window(
    tmp_path: Path, state: str, computed: tuple[str, ...]
) -> None:
    store = Store(tmp_path / "apsis.db", {"root": (), "child": "root"}, computed=computed)
    root = store.add("root")
    first = store.add("child", state="error")
    rerun = store.add("child", state=state, after=30 * 86400)

    (_, child) = (await store.tree(root)).nodes

    assert [r.run_id for r in child.runs] == [first.run_id, rerun.run_id]
    assert child.state == State[state]


@pytest.mark.asyncio
async def test_tree_looks_up_only_the_window_instances_it_lists(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = Store(tmp_path / "apsis.db", {"root": (), "child": "root"}, computed=("root",))
    root = store.add("root")
    store.add("child")
    # depends on another instance of the root
    store.add("child", "elsewhere")

    lookups = store.record(monkeypatch, "get_run_ids")
    await store.tree(root)

    today = {"date": "today"}
    assert [(l["job_id"], l["args"]) for l in lookups] == [("root", today), ("child", today)]


@pytest.mark.asyncio
async def test_tree_keeps_the_parents_the_window_found(tmp_path: Path) -> None:
    deps = {"root": (), "child": "root", "grandchild": "child"}
    store = Store(tmp_path / "apsis.db", deps, computed=("root", "child"))
    root = store.add("root")
    for date in ("d1", "d2"):
        store.add("child", date, dep_date="today")
    first = store.add("grandchild", dep_date="d1")
    # after the window and depends on another instance in the tree
    rerun = store.add("grandchild", dep_date="d2", after=30 * 86400)

    (*_, grandchild) = (await store.tree(root)).nodes

    assert [r.run_id for r in grandchild.runs] == [first.run_id, rerun.run_id]
    assert grandchild.parents == [_inst("child", date="d1")]


# read by window from the start, or once there are too many
@pytest.mark.parametrize("computed", [("root",), ()])
@pytest.mark.asyncio
async def test_tree_keeps_the_window_runs_for_too_many_runs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, computed: tuple[str, ...]
) -> None:
    monkeypatch.setattr(apsis.downstream, "MAX_LOOKUP_RUNS", 2)
    deps = {"root": (), "few": "root", "many": "root"}
    store = Store(tmp_path / "apsis.db", deps, computed=computed)
    root = store.add("root")
    few = [store.add("few", after=days * 86400) for days in (0, 30)]
    many = [store.add("many", after=days * 86400) for days in (0, 0, 30)]

    (_, *children) = (await store.tree(root)).nodes

    assert [[r.run_id for r in n.runs] for n in children] == [
        [r.run_id for r in few],
        [r.run_id for r in many[:2]],
    ]


@pytest.mark.parametrize("computed, parents", [("left", "right left"), ("right", "left right")])
@pytest.mark.asyncio
async def test_tree_lists_parents_found_by_args_and_by_window(
    tmp_path: Path, computed: str, parents: str
) -> None:
    deps = {"root": (), "left": "root", "right": "root", "join": ("left", "right")}
    store = Store(tmp_path / "apsis.db", deps, computed=(computed,))
    root = store.add("root")
    store.add("left")
    store.add("right")
    # outside the window so only found by args
    store.add("join", after=-30 * 86400)

    (*_, join) = (await store.tree(root)).nodes

    assert [p.job_id for p in join.parents] == parents.split()


@pytest.mark.asyncio
async def test_tree_reads_only_runs_with_the_args_in_pages(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(apsis.downstream, "PAGE_RUNS", 2)
    store = Store(tmp_path / "apsis.db", {"root": (), "child": "root"})
    root = store.add("root")
    runs = [root] + [store.add("child") for _ in range(3)]
    for n in range(5):
        store.add("child", f"other{n}")

    # the run ids are the first arg
    reads = store.record(monkeypatch, "get_briefs")
    monkeypatch.setattr(store.run_store, "page_briefs", None)
    await store.tree(root)

    reads = [r["job_id"] for r in reads]
    assert [len(r) for r in reads] == [1, 2, 1]
    assert set().union(*reads) == {r.run_id for r in runs}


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


@pytest.mark.asyncio
async def test_tree_looks_up_a_job_once_for_each_args(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    deps = {"root": (), "left": "root", "right": "root", "join": ("left", "right")}
    store = Store(tmp_path / "apsis.db", deps)
    root = store.add("root")
    for job_id in ("left", "right", "join"):
        store.add(job_id)

    lookups = store.record(monkeypatch, "get_run_ids")
    (*_, join) = (await store.tree(root)).nodes

    assert [p.job_id for p in join.parents] == ["left", "right"]
    assert sorted(l["job_id"] for l in lookups) == ["join", "left", "right", "root"]


# the instance read by window is then looked up by all of its args
@pytest.mark.parametrize("params, lookups, pages", [(["date"], 51, 0), (["date", "color"], 51, 1)])
@pytest.mark.asyncio
async def test_tree_caps_partial_lookups_of_a_job(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, params: list[str], lookups: int, pages: int
) -> None:
    deps = {"root": (), "up": "root", "down": "up"}
    store = Store(tmp_path / "apsis.db", deps, computed=("root",), params={"down": params})
    root = store.add("root")
    color = "red" if "color" in params else None
    dates = [f"d{i}" for i in range(51)]
    for date in dates:
        store.add("up", date, dep_date="today")
        store.add("down", date, color=color, dep_date=date)

    found = store.record(monkeypatch, "get_run_ids")
    read = store.record(monkeypatch, "page_briefs")
    tree = await store.tree(root)

    assert len(tree.nodes) == 1 + 2 * len(dates)
    assert [f["job_id"] for f in found].count("down") == lookups
    assert [r["job_id"] for r in read].count("down") == pages
