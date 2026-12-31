from collections.abc import Mapping, Sequence
import logging

from apsis.lib.json import check_schema
from apsis.lib.py import format_ctor, iterize
from apsis.runs import Instance, Run, RunStore, get_bind_args, template_expand
from apsis.states import State, reachable, state_names, to_states
from .base import Condition, RunStoreCondition, _bind

log = logging.getLogger(__name__)

# -------------------------------------------------------------------------------


def join_states(states):
    return "|".join(s.name for s in sorted(states, key=lambda s: s.value))


RETRIED_STATES = frozenset({State.failure, State.error})
UNFINISHED_STATES = frozenset(s for s in State if not s.finished)


def _retry_pending(run: Run, roots: set[str]) -> bool:
    """Returns true if `run` failed or errored with a retry pending and its chain root is in `roots`."""
    retry = run.meta.get("retry")
    if run.state not in RETRIED_STATES or not isinstance(retry, dict):
        return False
    root = retry.get("original", run.run_id)
    return retry.get("pending") is True and isinstance(root, str) and root in roots


class Dependency(RunStoreCondition):
    """
    Waits for a run in a given state or states.
    """

    DEFAULT_STATE = State.success

    def __init__(
        self,
        job_id,
        args={},
        *,
        states=DEFAULT_STATE,
        exist=None,
        enabled=None,
    ):
        args = {str(k): str(v) for k, v in args.items()}
        states = frozenset(iterize(states))
        assert all(isinstance(s, State) for s in states)
        if exist is not None:
            exist = frozenset(iterize(exist))
            assert all(isinstance(s, State) for s in exist)
            assert len(states - exist) == 0

        self.job_id = job_id
        self.args = args
        self.states = states
        self.exist = exist
        self._enabled = enabled

    def __repr__(self):
        return format_ctor(
            self,
            self.job_id,
            self.args,
            states=self.states,
            exist=self.exist,
            enabled=self.enabled,
        )

    def __str__(self):
        inst = Instance(self.job_id, self.args)
        states = join_states(self.states)
        exist = "" if self.exist is None else ", must exist as " + join_states(self.exist)
        return f"dependency {inst} is {states}{exist}"

    def to_jso(self):
        jso = {
            **super().to_jso(),
            "job_id": self.job_id,
            "args": self.args,
        }
        if self.states != {self.DEFAULT_STATE}:
            jso["states"] = state_names(self.states)
        if self.exist is not None:
            jso["exist"] = state_names(self.exist)
        return jso

    @classmethod
    def from_jso(cls, jso):
        with check_schema(jso) as pop:
            states = pop("states", default=cls.DEFAULT_STATE.name)
            states = {State[s] for s in iterize(states)}
            exist = pop("exist", default=None)
            if exist is True:
                # Require the existence of a run in any state from which one of
                # the target states is reachable.
                exist = {s for s in State if reachable(s) & states}
            elif exist is not None:
                exist = {State[s] for s in iterize(exist)}
            job_id = pop("job_id")
            if not isinstance(job_id, str):
                raise TypeError(
                    "job_id must be a string; if using Jinja2 templates,"
                    " make sure the value is quoted in YAML"
                    f" (e.g. job_id: '{{{{ region }}}}'); got {job_id!r}"
                )
            return cls(
                job_id,
                pop("args", default={}),
                states=states,
                exist=exist,
            )

    def _bind(self, run, jobs):
        bind_args = get_bind_args(run)
        job_id = template_expand(self.job_id, bind_args)
        job = jobs[job_id]
        args = _bind(job, self.args, run.inst.args, bind_args)
        return type(self)(
            job_id,
            args,
            states=self.states,
            exist=self.exist,
        )

    async def wait(self, run_store):
        # Wait for a matching run to transition into a matching state.
        relevant_states = self.exist | self.states if self.exist else self.states
        if self.states & RETRIED_STATES:
            relevant_states |= UNFINISHED_STATES
        with run_store.publisher.subscription(
            predicate=lambda m: m.job_id == self.job_id and m.args == self.args
        ) as sub:
            while True:
                _, runs = run_store.query(
                    job_id=self.job_id, args=self.args, state=relevant_states, limit_lookback=False
                )

                # Is the dependency satisfied?
                roots = {
                    r.meta["retry"]["original"]
                    for r in runs
                    if not r.state.finished
                    and isinstance(r.meta.get("retry"), dict)
                    and isinstance(r.meta["retry"].get("original"), str)
                }
                if any(r.state in self.states and not _retry_pending(r, roots) for r in runs):
                    return True

                # Check for runs in exist states, if indicated.
                if self.exist is not None and not any(r.state in self.exist for r in runs):
                    # No dependency run exists in a valid starting state.
                    inst = Instance(self.job_id, self.args)
                    return self.Transition(
                        State.error,
                        f"no dependency {inst} exists in {join_states(self.exist)}",
                    )

                # Wait for a matching run to transition.
                await anext(sub)


# -------------------------------------------------------------------------------


class PinnedDependency(Dependency):
    """
    Waits for one run of a job instance, or its last retry, to reach a state or states.
    """

    def __init__(
        self,
        job_id: str,
        args: Mapping[str, str],
        *,
        run_id: str,
        states: State | frozenset[State] = Dependency.DEFAULT_STATE,
    ):
        super().__init__(job_id, args, states=states)
        self.run_id = run_id

    def __str__(self) -> str:
        inst = Instance(self.job_id, self.args)
        return f"dependency {inst} run {self.run_id} is {join_states(self.states)}"

    def to_jso(self) -> dict:
        return {**super().to_jso(), "run_id": self.run_id}

    @classmethod
    def from_jso(cls, jso: dict) -> "PinnedDependency":
        with check_schema(jso) as pop:
            return cls(
                pop("job_id"),
                pop("args"),
                run_id=pop("run_id"),
                states=frozenset(to_states(pop("states", default=cls.DEFAULT_STATE))),
            )

    async def wait(self, run_store: RunStore) -> bool | Condition.Transition:
        inst = Instance(self.job_id, self.args)
        run_id = self.run_id
        # a run can go through these and move on before the wait wakes
        passing = self.states & UNFINISHED_STATES
        with run_store.publisher.subscription(
            predicate=lambda m: m.job_id == self.job_id and m.args == self.args
        ) as sub:
            while True:
                try:
                    _, run = run_store.get(run_id)
                except LookupError:
                    return self.Transition(State.error, f"no run {run_id} of {inst}")
                retry = run.meta.get("retry", {})
                if run.state in RETRIED_STATES and retry.get("pending"):
                    run_id = retry["next"]
                elif run.state in self.states:
                    return True
                elif run.state.finished:
                    return self.Transition(
                        State.skipped, f"upstream run {run_id} of {inst} is {run.state.name}"
                    )
                else:
                    msgs = [await anext(sub), *sub.drain()]
                    if any(m.run_id == run_id and m.state in passing for m in msgs):
                        return True
                    # start again from the pinned run since it may have been marked
                    run_id = self.run_id


def pin(conds: Sequence[Condition], run_ids: Mapping[Instance, str]) -> list[Condition]:
    """Returns `conds` with each dependency on an instance in `run_ids` pinned and moved first."""
    pinned = [
        PinnedDependency(c.job_id, c.args, run_id=run_ids[inst], states=c.states)
        if type(c) is Dependency and (inst := Instance(c.job_id, c.args)) in run_ids
        else c
        for c in conds
    ]
    # a stable sort, so the others keep their order
    return sorted(pinned, key=lambda c: not isinstance(c, PinnedDependency))


def get_pins(conds: Sequence[Condition] | None) -> dict[Instance, str]:
    """Returns the pinned run ID of each instance that `conds` pin."""
    return {
        Instance(c.job_id, c.args): c.run_id for c in conds or () if isinstance(c, PinnedDependency)
    }
