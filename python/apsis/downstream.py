"""
Job instances downstream of a run through dependency conditions.
"""

import asyncio
import contextlib
from collections import Counter, defaultdict
from collections.abc import Iterable, Sequence, Set
from dataclasses import dataclass, field
from graphlib import CycleError, TopologicalSorter
from heapq import heapify, heappop, heappush
from ora import Time
from typing import NamedTuple

from .cond.dependency import UNFINISHED_STATES, Dependency
from .config import RERUN_WINDOW_AFTER, RERUN_WINDOW_BEFORE
from .jobs import Job, Jobs
from .lib.itr import chunks
from .lib.parse import parse_duration
from .lib.py import get_cfg
from .runs import (
    Instance,
    Run,
    RunBrief,
    RunStore,
    is_template,
    run_number,
    template_expand,
)
from .scheduler import get_horizon
from .states import State

# ways to rerun downstream instances
CHOICES = ("not-succeeded", "everything")
# a run in one of these keeps its instance from being rerun with downstream runs
# schedule never awaits while a run is new, so a new run seen here is never going to run
BUSY_STATES = UNFINISHED_STATES - {State.new}
# most runs read before yielding to the event loop
PAGE_RUNS = 200
# most runs looked up by args before reading by schedule time instead
MAX_LOOKUP_RUNS = 10 * PAGE_RUNS
# most lookups of one job by only some of its params before reading by schedule time instead
MAX_PARTIAL_LOOKUPS = 50
# most trees built at once
MAX_TREE_BUILDS = 2

# a whole run if it's in memory, else only what the tree needs of it
TreeRun = Run | RunBrief
# runs of each instance of a job and its instances under each parent
Grouped = tuple[dict[Instance, list[TreeRun]], dict[Instance, set[Instance]]]


def _is_busy(run: TreeRun) -> bool:
    """True if `run` keeps its instance from being rerun."""
    return not run.expected and run.state in BUSY_STATES


@dataclass
class Node:
    """A job instance in a downstream tree."""

    inst: Instance
    # oldest first
    runs: list[TreeRun]
    # the job's rerun value, or none if the job is unknown
    rerun: str | None
    # parents in the tree, starting with the tree parent
    parents: list[Instance] = field(default_factory=list)
    # upstreams outside the tree with no run that meets it or is unfinished
    waits_on: list[Instance] = field(default_factory=list)

    @property
    def newest_unexpected(self) -> TreeRun | None:
        """The newest run that isn't expected, or none."""
        return next((r for r in reversed(self.runs) if not r.expected), None)

    @property
    def _deciding_run(self) -> TreeRun:
        """The newest run not expected or left new, a busy one if any, else the newest run."""
        busy = filter(_is_busy, reversed(self.runs))
        ran = (r for r in reversed(self.runs) if not r.expected and r.state != State.new)
        return next(busy, None) or next(ran, None) or self.runs[-1]

    @property
    def state(self) -> State:
        """The state of the deciding run."""
        return self._deciding_run.state

    @property
    def in_flight(self) -> bool:
        """True if the deciding run isn't finished."""
        return not self._deciding_run.state.finished

    def to_jso(self) -> dict:
        deciding = self._deciding_run
        return {
            **_instance_to_jso(self.inst),
            "run_ids": [r.run_id for r in self.runs],
            "run_id": deciding.run_id,
            "state": self.state.name,
            "state_reason": deciding.meta.get("state_reason"),
            "rerun": self.rerun,
            "parents": [_instance_to_jso(p) for p in self.parents],
            "waits_on": [_instance_to_jso(i) for i in self.waits_on],
        }


class LeftOut(NamedTuple):
    """Why an instance isn't rerun."""

    reason: str
    # the parent that isn't being rerun, if that's the reason
    parent: Instance | None = None


def get_left_out(
    nodes: Sequence[Node], choice: str, excluded: Set[Instance] = frozenset()
) -> dict[Instance, LeftOut]:
    """Returns the downstream instances that a `choice` rerun of `nodes[0]` leaves out."""
    # the root is always rerun
    root, *downstream = nodes
    # nodes in or under a cycle never get a place in the order
    ordered = {n.inst for n in get_creation_order(downstream)}
    # what the root depends on, directly or not, is in a cycle through the root
    by_inst = {n.inst: n for n in nodes}
    above = set()
    pending = list(root.parents)
    while pending:
        inst = pending.pop()
        if inst not in above and inst != root.inst:
            above.add(inst)
            pending += by_inst[inst].parents

    def get_reason(node: Node) -> str | None:
        if node.in_flight:
            return "in-flight"
        if node.inst in excluded:
            return "excluded"
        if node.rerun == "never":
            return "never"
        if node.state == State.success and choice == "not-succeeded":
            return "succeeded"
        if node.inst not in ordered or node.inst in above:
            return "cycle"
        return None

    left_out = {n.inst: LeftOut(r) for n in downstream if (r := get_reason(n)) is not None}
    failed = {n.inst for n in downstream if not n.in_flight and n.state != State.success}

    # a succeeded instance needs every parent rerun and others only the failed ones
    needs = [
        n.parents if n.state == State.success else [p for p in n.parents if p in failed]
        for n in downstream
    ]
    # walk positions of the nodes that need each instance
    needed_by = defaultdict(list)
    for i, parents in enumerate(needs):
        for parent in parents:
            needed_by[parent].append(i)

    # nodes to leave out, ordered as if passing over all of them until nothing changes, since
    # that order picks which parent is named
    pending = [(0, i) for inst in left_out for i in needed_by[inst]]
    heapify(pending)
    while pending:
        sweep, i = heappop(pending)
        inst = downstream[i].inst
        if inst not in left_out:
            left_out[inst] = LeftOut("needs-parent", next(p for p in needs[i] if p in left_out))
            # a node earlier in walk order waits for the next pass
            for j in needed_by[inst]:
                heappush(pending, (sweep + (j < i), j))
    return left_out


def get_creation_order(nodes: Sequence[Node]) -> list[Node]:
    """Returns `nodes` with each after its parents among them, without any in or under a cycle."""
    # work on walk order positions since instances are slow to hash
    position = {n.inst: i for i, n in enumerate(nodes)}
    sorter = TopologicalSorter(
        {i: [position[p] for p in n.parents if p in position] for i, n in enumerate(nodes)}
    )
    # with a cycle it still gives the nodes that aren't in or under one
    with contextlib.suppress(CycleError):
        sorter.prepare()
    order = []
    while ready := sorter.get_ready():
        order += (nodes[i] for i in ready)
        sorter.done(*ready)
    return order


@dataclass
class Batch:
    """The runs a rerun batch created."""

    batch_id: str | None = None
    # how many runs it set out to create
    planned: int = 0
    # in creation order
    run_ids: list[str] = field(default_factory=list)
    # instances left alone though they were named or about to be rerun
    changed: list[Instance] = field(default_factory=list)

    def changed_to_jso(self) -> list[dict]:
        """Returns the instances left alone as the API has them."""
        return [_instance_to_jso(i) for i in self.changed]


@dataclass
class Tree:
    """A run's instance and the instances downstream of it."""

    # the root, then downstream instances in walk order
    nodes: list[Node]
    # the rerun batch of the root's deciding run, if that's unfinished
    root_batch: str | None = None

    def to_jso(self) -> dict:
        root, *downstream = self.nodes
        left_out = {c: get_left_out(self.nodes, c) for c in CHOICES}
        return {
            "root": root.to_jso() | {"rerun_batch": self.root_batch},
            "instances": [
                n.to_jso()
                | {"choices": {c: _choice_to_jso(left_out[c].get(n.inst)) for c in CHOICES}}
                for n in downstream
            ],
            "counts": {c: len(downstream) - len(left_out[c]) for c in CHOICES},
        }


def exclude_jobs(tree: dict, job_ids: Set[str]) -> dict:
    """Returns a downstream `tree` from the API without `job_ids` and all that's below them."""

    def to_inst(jso: dict) -> Instance:
        return Instance(jso["job_id"], jso["args"])

    dependents = defaultdict(list)
    for node in tree["instances"]:
        for parent in node["parents"]:
            dependents[to_inst(parent)].append(to_inst(node))

    # the excluded instance above each instance below one
    above = {}
    pending = [(to_inst(n), to_inst(n)) for n in tree["instances"] if n["job_id"] in job_ids]
    while pending:
        inst, top = pending.pop()
        for dependent in dependents[inst]:
            if dependent not in above:
                above[dependent] = top
                pending.append((dependent, top))

    def leave_out(node: dict) -> dict:
        choices = node["choices"]
        if node["job_id"] in job_ids:
            choices = dict.fromkeys(choices, _choice_to_jso(LeftOut("excluded")))
        elif (top := above.get(to_inst(node))) is not None:
            needs = _choice_to_jso(LeftOut("needs-parent", top))
            choices = {c: needs if v["included"] else v for c, v in choices.items()}
        return node | {"choices": choices}

    instances = [leave_out(n) for n in tree["instances"]]
    counts = {c: sum(n["choices"][c]["included"] for n in instances) for c in tree["counts"]}
    return tree | {"instances": instances, "counts": counts}


def _instance_to_jso(inst: Instance) -> dict:
    return {"job_id": inst.job_id, "args": inst.args}


def _choice_to_jso(left_out: LeftOut | None) -> dict:
    if left_out is None:
        return {"included": True, "reason": None, "parent": None}
    parent = None if left_out.parent is None else _instance_to_jso(left_out.parent)
    return {"included": False, "reason": left_out.reason, "parent": parent}


def _window_time(run: TreeRun) -> Time:
    """Returns the schedule time of `run`, or its run store timestamp if it has none."""
    return run.times.get("schedule", run.timestamp)


def get_dependencies(run: TreeRun) -> Iterable[tuple[Instance, frozenset[State]]]:
    """Returns the instance and states of each dependency of `run`."""
    if isinstance(run, RunBrief):
        return run.dependencies
    conds = run.conds or ()
    return [(Instance(c.job_id, c.args), c.states) for c in conds if isinstance(c, Dependency)]


def get_upstream(runs: Iterable[TreeRun]) -> set[Instance]:
    """Returns the instances that the bound dependencies of `runs` name."""
    upstream = set()
    for run in runs:
        if isinstance(run, RunBrief):
            upstream |= run.upstream
        else:
            upstream.update(i for i, _ in get_dependencies(run))
    return upstream


def get_lookups(
    job: Job, parent: Instance, parent_params: Set[str] | None
) -> list[dict[str, str]] | None:
    """Returns args that find the runs of `job` depending on `parent`, or none if args can't."""
    if parent_params is None:
        return None
    shared = {p: v for p, v in parent.args.items() if p in parent_params}
    lookups = []
    for cond in job.conds:
        if not isinstance(cond, Dependency) or cond.enabled is False:
            continue
        # a templated job id may expand to the parent job
        if cond.job_id != parent.job_id and not is_template(cond.job_id):
            continue
        try:
            if any(
                p in cond.args
                and not is_template(cond.args[p])
                and template_expand(cond.args[p], {}) != v
                for p, v in shared.items()
            ):
                # a constant differs from the parent's arg
                continue
        except SyntaxError:
            return None
        args = {p: v for p, v in shared.items() if p in job.params and p not in cond.args}
        if not args:
            return None
        lookups.append(args)
    return lookups


async def get_tree(run_store: RunStore, jobs: Jobs, cfg: dict, run: Run) -> Tree:
    """Walks the instances downstream of `run` breadth first, yielding to the event loop."""
    time = _window_time(run)
    # an --override gives these as strings
    before = get_cfg(cfg, "rerun.downstream.window_before", RERUN_WINDOW_BEFORE)
    after = get_cfg(cfg, "rerun.downstream.window_after", RERUN_WINDOW_AFTER)
    since, until = time - parse_duration(before), time + parse_duration(after)
    horizon = get_horizon(cfg)
    loaded = {}
    partial_lookups = Counter()

    def in_window(run: TreeRun) -> bool:
        """Returns true if `run` is in the schedule time window."""
        return since <= _window_time(run) < until

    async def read_window(job_id: str) -> list[TreeRun]:
        """Returns the runs of `job_id` in the schedule time window."""
        # expected runs are only in the db once they start
        runs = {r.run_id: r for r in run_store.get_expected_runs(job_id) if in_window(r)}
        cursor = None
        while True:
            page = run_store.page_briefs(job_id, cursor=cursor, limit=PAGE_RUNS)
            for r in filter(in_window, page):
                runs.setdefault(r.run_id, r)
            await asyncio.sleep(0)
            # lower run numbers were created earlier still, too early to be in the window
            # unless scheduled more than one horizon ahead
            if len(page) < PAGE_RUNS or page[-1].timestamp < since - horizon:
                return list(runs.values())
            cursor = page[-1].run_id

    async def read_args(job_id: str, args: dict[str, str]) -> list[TreeRun] | None:
        """Returns runs of `job_id` with `args`, or none if unusable."""
        try:
            # args with every param of the job can seek the index
            exact = args.keys() >= jobs.get_job(job_id).params
        except LookupError:
            exact = False
        if not exact:
            if partial_lookups[job_id] == MAX_PARTIAL_LOOKUPS:
                return None
            partial_lookups[job_id] += 1
        run_ids = run_store.get_run_ids(
            job_id, args=args if exact else None, with_args=args, limit=MAX_LOOKUP_RUNS + 1
        )
        # expected runs aren't in the db
        runs = [
            r
            for r in run_store.get_expected_runs(job_id)
            if (r.inst.args == args if exact else args.items() <= r.inst.args.items())
        ]
        await asyncio.sleep(0)
        if run_ids is None or len(run_ids) + len(runs) > MAX_LOOKUP_RUNS:
            return None
        for page in chunks(run_ids, PAGE_RUNS):
            runs += run_store.get_briefs(page)
            await asyncio.sleep(0)
        return runs

    async def load(job_id: str, args: dict[str, str] | None) -> Grouped | None:
        """Returns grouped runs of `job_id` with `args`, or in the window if `args` is none."""
        key = job_id, None if args is None else frozenset(args.items())
        if key not in loaded:
            runs = await (read_window(job_id) if args is None else read_args(job_id, args))
            if runs is None:
                loaded[key] = None
            else:
                insts, under = defaultdict(list), defaultdict(set)
                for r in sorted(runs, key=lambda r: run_number(r.run_id)):
                    insts[r.inst].append(r)
                for i, (inst, inst_runs) in enumerate(insts.items(), 1):
                    # runs before the window only count if none are later or they're busy
                    if any(_window_time(r) >= since for r in inst_runs):
                        insts[inst] = [
                            r for r in inst_runs if _window_time(r) >= since or _is_busy(r)
                        ]
                    for parent in get_upstream(insts[inst]):
                        under[parent].add(inst)
                    if i % PAGE_RUNS == 0:
                        await asyncio.sleep(0)
                loaded[key] = insts, under
        return loaded[key]

    async def find(job_id: str, lookups: list[dict[str, str]] | None) -> list[Grouped]:
        """Returns grouped runs of `job_id` for each lookup, or of the window if one fails."""
        if lookups is not None:
            found = [await load(job_id, a) for a in lookups]
            if None not in found:
                return found
        return [await load(job_id, None)]

    try:
        rerun = jobs.get_job(run.inst.job_id).get_rerun(cfg)
    except LookupError:
        # the job was removed
        rerun = None

    insts, _ = await load(run.inst.job_id, run.inst.args) or await load(run.inst.job_id, None)
    root_runs = insts.get(run.inst, [])
    if run not in root_runs:
        # the run asked about is always listed
        root_runs = sorted([*root_runs, run], key=lambda r: run_number(r.run_id))
    root = Node(run.inst, root_runs, rerun)
    nodes = {root.inst: root}
    walk = [root]
    # nodes added from a window read, which may not have all of their runs
    windowed = []
    # walk grows as it goes
    for node in walk:
        try:
            params = jobs.get_job(node.inst.job_id).params
        except LookupError:
            # the root's job was removed
            params = None
        children = {}
        window_jobs = set()
        for job_id in jobs.get_dependents(node.inst.job_id):
            lookups = get_lookups(jobs.get_job(job_id), node.inst, params)
            found = await find(job_id, lookups)
            if found and found[0] is loaded.get((job_id, None)):
                window_jobs.add(job_id)
            for insts, under in found:
                children |= {i: insts[i] for i in under.get(node.inst, ())}

        # same order as comparing instances, without sorting args each time
        for inst in sorted(children, key=lambda i: (i.job_id, tuple(i.args.items()))):
            if inst not in nodes:
                rerun = jobs.get_job(inst.job_id).get_rerun(cfg)
                nodes[inst] = Node(inst, children[inst], rerun, [node.inst])
                walk.append(nodes[inst])
                if inst.job_id in window_jobs:
                    windowed.append(nodes[inst])
        await asyncio.sleep(0)

    # any instance in the tree that a node depends on is a parent, the tree parent first
    order = {n.inst: i for i, n in enumerate(walk)}
    for node in walk:
        others = [i for i in get_upstream(node.runs).difference(node.parents) if i in order]
        node.parents += sorted(others, key=order.__getitem__)
        await asyncio.sleep(0)

    # give these the runs a lookup by args gives, after the parents so the edges don't change
    for node in windowed:
        if grouped := await load(node.inst.job_id, node.inst.args):
            node.runs = grouped[0].get(node.inst, node.runs)

    # find the dependencies outside the tree that won't be met by themselves
    dependencies = []
    for i, node in enumerate(walk, 1):
        dependencies.append(get_dependencies(node._deciding_run))
        if i % PAGE_RUNS == 0:
            await asyncio.sleep(0)
    outside = {d for d in set().union(*dependencies) if d[0] not in order}
    unmet = set()
    for page in chunks(outside, PAGE_RUNS):
        unmet |= run_store.get_unmet(page, busy=BUSY_STATES)
        await asyncio.sleep(0)
    for node, found in zip(walk, dependencies, strict=True):
        node.waits_on = sorted({i for i, _ in unmet.intersection(found)})

    tree = Tree(walk)
    deciding = root._deciding_run
    # a brief doesn't have the batch, and an expected run is never in one
    if root.in_flight and not deciding.expected:
        _, deciding = run_store.get(deciding.run_id)
        tree.root_batch = deciding.meta.get("rerun_batch", {}).get("id")
    return tree
