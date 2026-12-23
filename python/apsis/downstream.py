"""
Job instances downstream of a run through dependency conditions.
"""

import asyncio
from collections import defaultdict
from collections.abc import Sequence, Set
from dataclasses import dataclass, field
from ora import Time
from typing import NamedTuple

from .cond.dependency import Dependency
from .config import RERUN_MAX_RUNS, RERUN_WINDOW_AFTER, RERUN_WINDOW_BEFORE
from .jobs import Jobs
from .lib.py import get_cfg
from .runs import Instance, Run, RunStore
from .scheduler import get_horizon
from .states import State

# ways to rerun downstream instances
CHOICES = ("not-succeeded", "always")
# most runs read before yielding to the event loop
PAGE_RUNS = 200


@dataclass
class Node:
    """A job instance in a downstream tree."""

    inst: Instance
    # oldest first
    runs: list[Run]
    # the job's rerun value, or none if the job is unknown
    rerun: str | None
    depth: int = 0
    # parents in the tree, starting with the tree parent
    parents: list[Instance] = field(default_factory=list)

    @property
    def state(self) -> State:
        """Success if any run succeeded, else the state of the newest run."""
        if any(r.state == State.success for r in self.runs):
            return State.success
        return self.runs[-1].state

    @property
    def in_flight(self) -> bool:
        """True if the newest run isn't finished."""
        return not self.runs[-1].state.finished

    def to_jso(self) -> dict:
        newest = self.runs[-1]
        return {
            **_instance_to_jso(self.inst),
            "run_ids": [r.run_id for r in self.runs],
            "state": self.state.name,
            "state_reason": newest.meta.get("state_reason") if newest.state == self.state else None,
            "rerun": self.rerun,
            "depth": self.depth,
            "parents": [_instance_to_jso(p) for p in self.parents],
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
    downstream = nodes[1:]

    def get_reason(node: Node) -> str | None:
        if node.in_flight:
            return "in-flight"
        if node.inst in excluded:
            return "excluded"
        if node.rerun == "never":
            return "never"
        if node.state == State.success and (choice == "not-succeeded" or node.rerun != "always"):
            return "succeeded"
        return None

    left_out = {n.inst: LeftOut(r) for n in downstream if (r := get_reason(n)) is not None}
    failed = {n.inst for n in downstream if not n.in_flight and n.state != State.success}

    def blocks(parent: Instance, node: Node) -> bool:
        # a succeeded instance needs every parent rerun and others only the failed ones
        return parent in left_out and (node.state == State.success or parent in failed)

    # a parent may come later in walk order so repeat until nothing changes
    changed = True
    while changed:
        changed = False
        for node in downstream:
            if node.inst not in left_out:
                parent = next((p for p in node.parents if blocks(p, node)), None)
                if parent is not None:
                    left_out[node.inst] = LeftOut("needs-parent", parent)
                    changed = True
    return left_out


@dataclass
class Tree:
    """A run's instance and the instances downstream of it."""

    # the root, then downstream instances in walk order
    nodes: list[Node]
    # whether instances past the cap are missing
    truncated: bool

    def to_jso(self) -> dict:
        root, *downstream = self.nodes
        left_out = {c: get_left_out(self.nodes, c) for c in CHOICES}
        return {
            "root": root.to_jso(),
            "instances": [
                n.to_jso()
                | {"choices": {c: _choice_to_jso(left_out[c].get(n.inst)) for c in CHOICES}}
                for n in downstream
            ],
            "truncated": self.truncated,
            "counts": {c: len(downstream) - len(left_out[c]) for c in CHOICES},
        }


def _instance_to_jso(inst: Instance) -> dict:
    return {"job_id": inst.job_id, "args": inst.args}


def _choice_to_jso(left_out: LeftOut | None) -> dict:
    if left_out is None:
        return {"included": True, "reason": None, "parent": None}
    parent = None if left_out.parent is None else _instance_to_jso(left_out.parent)
    return {"included": False, "reason": left_out.reason, "parent": parent}


def _window_time(run: Run) -> Time:
    """Returns the schedule time of `run`, or its run store timestamp if it has none."""
    return run.times.get("schedule", run.timestamp)


async def get_tree(run_store: RunStore, jobs: Jobs, cfg: dict, run: Run) -> Tree:
    """Walks the instances downstream of `run` breadth first, yielding to the event loop."""
    time = _window_time(run)
    since = time - get_cfg(cfg, "rerun.downstream.window_before", RERUN_WINDOW_BEFORE)
    until = time + get_cfg(cfg, "rerun.downstream.window_after", RERUN_WINDOW_AFTER)
    horizon = get_horizon(cfg)
    max_runs = get_cfg(cfg, "rerun.downstream.max_runs", RERUN_MAX_RUNS)
    loaded = {}

    async def load(
        job_id: str,
    ) -> tuple[dict[Instance, list[Run]], dict[Instance, set[Instance]]]:
        """Returns runs of each instance of `job_id` and its instances under each parent."""
        if job_id not in loaded:
            runs, cursor = [], None
            while True:
                page, cursor = run_store.query_page(
                    job_id=job_id, cursor=cursor, limit=PAGE_RUNS, limit_lookback=False
                )
                runs += [r for r in page if since <= _window_time(r) < until]
                await asyncio.sleep(0)
                # lower run numbers were created earlier still, too early to be in the window
                # unless scheduled more than one horizon ahead
                if cursor is None or page[-1].timestamp < since - horizon:
                    break

            insts, under = defaultdict(list), defaultdict(set)
            for r in reversed(runs):
                insts[r.inst].append(r)
                for cond in r.conds or ():
                    if isinstance(cond, Dependency):
                        under[Instance(cond.job_id, cond.args)].add(r.inst)
            loaded[job_id] = insts, under
        return loaded[job_id]

    root_insts, _ = await load(run.inst.job_id)
    try:
        rerun = jobs.get_job(run.inst.job_id).get_rerun(cfg)
    except LookupError:
        # the job was removed
        rerun = None

    root = Node(run.inst, root_insts.get(run.inst) or [run], rerun)
    nodes = {root.inst: root}
    walk = [root]
    truncated = False
    # walk grows as it goes
    for node in walk:
        children = {}
        for job_id in jobs.get_dependents(node.inst.job_id):
            insts, under = await load(job_id)
            children |= {i: insts[i] for i in under.get(node.inst, ())}

        for inst in sorted(children):
            if inst == root.inst:
                continue
            if inst not in nodes:
                if len(walk) > max_runs:
                    truncated = True
                    continue
                rerun = jobs.get_job(inst.job_id).get_rerun(cfg)
                nodes[inst] = Node(inst, children[inst], rerun, node.depth + 1)
                walk.append(nodes[inst])
            nodes[inst].parents.append(node.inst)
        await asyncio.sleep(0)

    return Tree(walk, truncated)
