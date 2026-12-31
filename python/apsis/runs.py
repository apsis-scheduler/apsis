import asyncio
from collections import defaultdict, namedtuple
from collections.abc import Set
from dataclasses import dataclass
import functools
import itertools
import jinja2
import logging
import ora
from ora import now, Time
import re
import shlex
from typing import TYPE_CHECKING, Any, Iterable, Iterator

import ujson

from .exc import SchemaError
from .states import State, TRANSITIONS, ACTIVE_STATES, to_state, to_states
from .lib.asyn import Publisher
from .lib.calendar import get_calendar
from .lib.itr import chunks
from .lib.memo import memoize
from .lib.py import format_ctor, iterize

if TYPE_CHECKING:
    from .run_window import RunWindow, WindowSpec

log = logging.getLogger(__name__)

# Chosen empirically to balance performance and GC pressure. Smaller batches can be deallocated before they cause a
# gen 0 collection
SUMMARY_PAGE_SIZE = 256

# -------------------------------------------------------------------------------


class TransitionError(RuntimeError):
    def __init__(self, from_state, to_state):
        super().__init__(f"cannot transition from {from_state} to {to_state}")


class RunError(RuntimeError):
    pass


class MissingArgumentError(RunError):
    def __init__(self, run, *args):
        super().__init__(f"missing args ({', '.join(args)}) for job {run.inst.job_id}")


class ExtraArgumentError(RunError):
    def __init__(self, run, *args):
        super().__init__(f"extra args ({', '.join(args)}) for job {run.inst.job_id}")


# -------------------------------------------------------------------------------


class Instance:
    """
    A job with bound parameters.  Not user-visible.
    """

    __slots__ = (
        "job_id",
        "args",
        "_hash",
    )

    def __init__(self, job_id, args):
        self.job_id = job_id
        self.args = dict(sorted((str(k), str(v)) for k, v in args.items()))
        # worked out once since a downstream tree hashes instances many times
        self._hash = hash(job_id) ^ hash(tuple(self.args.items()))

    def __repr__(self):
        return format_ctor(self, self.job_id, self.args)

    def __str__(self):
        return "{}({})".format(
            self.job_id, " ".join("{}={}".format(k, v) for k, v in self.args.items())
        )

    def __hash__(self):
        return self._hash

    def __eq__(self, other):
        return (
            (self.job_id == other.job_id and self.args == other.args)
            if isinstance(other, Instance)
            else NotImplemented
        )

    def __lt__(self, other):
        return (
            (
                self.job_id < other.job_id
                or (
                    self.job_id == other.job_id
                    and sorted(self.args.items()) < sorted(other.args.items())
                )
            )
            if isinstance(other, Instance)
            else NotImplemented
        )

    def to_jso(self):
        return [self.job_id, self.args]

    @classmethod
    def from_jso(cls, jso):
        job_id, args = jso
        return cls(job_id, args)


# -------------------------------------------------------------------------------


class _Undefined(jinja2.StrictUndefined):
    """
    Custom Jinja2 undefined type that throws `NameError`.
    """

    def __init__(self, *args, name, **kw_args):
        raise NameError(f"name '{name}' is not defined")


_JINJA_ENV = jinja2.Environment(
    undefined=_Undefined,
)


def _is_literal(ast: jinja2.nodes.Template) -> bool:
    """
    Returns true if parsed template `ast` contains only literal text.
    """
    return all(
        isinstance(node, jinja2.nodes.Output)
        and all(isinstance(n, jinja2.nodes.TemplateData) for n in node.nodes)
        for node in ast.body
    )


@memoize
def _get_template(template: str) -> jinja2.Template | str:
    """
    Returns the compiled Jinja2 template for `template`, or its rendered text
    if it contains only literal text.
    """
    try:
        compiled = _JINJA_ENV.from_string(template)
    except jinja2.TemplateSyntaxError as exc:
        raise SyntaxError(str(exc))
    return compiled.render() if _is_literal(_JINJA_ENV.parse(template)) else compiled


def is_template(string):
    """
    Returns true if `string` contains Jinja2 template syntax.
    """
    s = str(string)
    return "{{" in s or "{%" in s


def template_expand(template, args):
    """
    Expands Jinja2-style `template` with names from `args`.

    :raise SyntaxError:
      The template doesn't conform to Jinja2 syntax.
    :raise NameError:
      The template references a name not in `args`.
    """
    template = _get_template(str(template))
    return template if isinstance(template, str) else template.render(args)


def arg_to_bool(arg):
    if arg in ("true", "True"):
        return True
    elif arg in ("false", "False"):
        return False
    else:
        return bool(arg)


def eval_enabled(enabled, args):
    """
    Evaluates an `enabled` field value.

    :param enabled:
      `None` (always active), a `bool`, or a Jinja2 template string.
    :param args:
      Template expansion context.
    :return:
      True if active, False if skipped.
    """
    if enabled is None:
        return True
    if isinstance(enabled, bool):
        return enabled
    result = template_expand(enabled, args)
    return arg_to_bool(result)


def join_args(argv):
    return " ".join(shlex.quote(a) for a in argv)


def propagate_args(old_args, job, new_args):
    """
    Propagates args from `old_args` to `new_args` if needed for `job`.

    Returns an arg dict, containing `new_args` plus any args that are missing
    for `job` but available in `old_args`.
    """
    args = {p: old_args[p] for p in job.params if p in old_args}
    args.update(new_args)
    return args


# -------------------------------------------------------------------------------


class Run:
    # FIXME: Make the attributes read-only.
    __slots__ = (
        "inst",
        "run_id",
        "timestamp",
        "state",
        "expected",
        "conds",
        "actions",
        "program",
        "times",
        "meta",
        "message",
        "run_state",
        "_rowid",
    )

    def __init__(self, inst, *, expected=False):
        """
        :param expected:
          True if this run was scheduled from a job schedule.  A run scheduled
          from a job schedule is subject to change, as the job's schedules may
          change.
        """
        self.inst = inst

        self.run_id = None
        self.timestamp = None

        self.state = State.new
        self.expected = bool(expected)
        self.conds = None
        self.actions = None
        self.program = None
        # Timestamps for state transitions and other events.
        self.times = {}
        # Additional run metadata.
        self.meta = {}
        # User message explaining the state.
        self.message = None
        # State information specific to the program, for a running run.
        self.run_state = None

    def __hash__(self):
        return hash(self.run_id)

    def __eq__(self, other):
        return other.run_id == self.run_id

    def __repr__(self):
        return format_ctor(self, self.run_id, self.inst, state=self.state)

    def __str__(self):
        return f"{self.run_id} {self.state.name} {self.inst}"

    def _transition(
        self,
        timestamp,
        state,
        *,
        meta={},
        times={},
        message=None,
        run_state=None,
        force=False,
    ):
        """
        :param force:
          Transition outside of the state model.
        :param meta:
          Metadata updates.  Sets or replaces run metadata keys from this
          mapping.
        """
        # Check that this is a valid transition.
        if not force and self.state not in TRANSITIONS[state]:
            raise TransitionError(self.state, state)

        assert all(isinstance(t, Time) and t.valid for t in times.values())

        # Update attributes.
        self.timestamp = timestamp
        self.message = None if message is None else str(message)
        self.meta.update(meta)
        self.times[state.name] = self.timestamp
        self.times.update(times)
        self.run_state = run_state

        # Compute and add elapsed time.
        start = self.times.get("running")
        end = self.times.get("success", self.times.get("failure"))
        if start is not None and end is not None:
            elapsed = end - start
            self.meta["elapsed"] = elapsed

        # Transition to the new state.
        self.state = state


@dataclass(eq=False)
class RunBrief:
    """The parts of a stored run that a downstream tree reads, named as in `Run`."""

    run_id: str
    inst: Instance
    timestamp: Time
    # just the schedule time, if it has one
    times: dict[str, Time]
    state: State
    # just the state reason
    meta: dict[str, str | None]
    conds_json: str | None
    # expected runs aren't stored
    expected = False

    @property
    def upstream(self) -> frozenset[Instance]:
        """The instances that the run's dependencies name."""
        return self.__parsed[0]

    @property
    def dependencies(self) -> list[tuple[Instance, frozenset[State]]]:
        """The instance and states of each of the run's dependencies."""
        # converted only here since few runs are asked
        return [(i, frozenset(to_states(s))) for i, s in self.__parsed[1]]

    @property
    def __parsed(self) -> tuple[frozenset[Instance], tuple[tuple[Instance, object], ...]]:
        """The stored conditions, parsed."""
        try:
            return _parse_dependencies(self.conds_json or "[]")
        except LookupError as exc:
            # an unknown type or a missing key
            raise SchemaError(f"bad condition of {self.run_id}: {exc!r}") from exc


# runs of one instance mostly have the same conditions
@functools.lru_cache(maxsize=32768)
def _parse_dependencies(
    conds_json: str,
) -> tuple[frozenset[Instance], tuple[tuple[Instance, object], ...]]:
    """Returns the instances that stored dependencies name, and each of them with its states."""
    # the conditions import this module
    from .cond.base import Condition
    from .cond.dependency import Dependency

    dependencies = tuple(
        (Instance(c["job_id"], c.get("args", {})), c.get("states", Dependency.DEFAULT_STATE))
        for c in ujson.loads(conds_json)
        if issubclass(Condition.TYPE_NAMES.get_type(c["type"]), Dependency)
    )
    return frozenset([i for i, _ in dependencies]), dependencies


def validate_args(run, params):
    """
    Checks that a run's args match job params.
    """
    args = frozenset(run.inst.args)
    missing, extra = params - args, args - params
    if missing:
        raise MissingArgumentError(run, *missing)
    if extra:
        raise ExtraArgumentError(run, *extra)


# -------------------------------------------------------------------------------
# Binding

# Matches run args to job params to fully instantiate the run's components.

BIND_ARGS = {
    **{
        n: getattr(ora, n)
        for n in (
            "Date",
            "Daytime",
            "Time",
            "TimeZone",
            "to_local",
            "from_local",
        )
    },
    "format": format,
    "get_calendar": get_calendar,
}


def get_bind_args(run):
    """
    Returns args available to template expansion for `run`.
    """
    return {
        **BIND_ARGS,
        "run_id": run.run_id,
        "job_id": run.inst.job_id,
        **run.inst.args,
    }


def bind(run, job, jobs):
    if run.actions is None:
        # FIXME: Actions aren't bound, but may be in the future.
        run.actions = list(job.actions)
    if run.conds is None:
        run.conds = [bc for c in job.conds if (bc := c.bind(run, jobs)) is not None]
    if run.program is None:
        run.program = job.program.bind(get_bind_args(run))


# -------------------------------------------------------------------------------


_RUN_ID_REGEX = re.compile(r"r([0-9]+)")


def run_number(run_id: str) -> int:
    """
    Returns the integer N from a run_id of the form rN.

    :raise ValueError:
      `run_id` is not rN with N a non-negative integer.
    """
    match = _RUN_ID_REGEX.fullmatch(run_id) if isinstance(run_id, str) else None
    if match is None:
        raise ValueError(f"invalid run_id: {run_id!r}")
    return int(match.group(1))


def _in_schedule_span(run: Run, schedule_since, schedule_until) -> bool:
    """
    Returns true iff `run`'s nominal (schedule) time is in
    `[schedule_since, schedule_until)`, where either bound may be None.  A run
    with no schedule time is never in a span.
    """
    time = run.times.get("schedule")
    return (
        time is not None
        and (schedule_since is None or time >= schedule_since)
        and (schedule_until is None or time < schedule_until)
    )


class RunStore:
    """
    Storage API that stitches together cached in-memory runs and data from the DB. Additionally it keeps cached run
    summary data in the DB up-to-date.

    - Stores runs in all states.
    - Satisfies run queries.
    """

    Message = namedtuple("Message", ("run_id", "job_id", "args", "state"))

    def __init__(self, db, *, lookback: float | None):
        """
        :param lookback:
          Max run age in seconds for lookback limited queries, or None for no limit.
        """
        self.__run_db = db.run_db
        self.__summary_db = db.run_summary_db
        self.__next_run_id_db = db.next_run_id_db

        self.__lookback = lookback

        # in-memory storage of scheduled runs that came from a schedule ie not reruns or adhoc runs
        # all runs are not expected unless they came from the scheduler
        self.__expected_runs: dict[str, Run] = {}
        # the same runs by job id, changed only by __add_expected and __pop_expected
        self.__job_expected_runs: defaultdict[str, dict[str, Run]] = defaultdict(dict)

        # in-memory mirror of runs in an active state (see ACTIVE_STATES).
        # populated on transition-in via update() and on-demand via get()/
        # query(); evicted on transition to a finished state.
        self.__active_runs: dict[str, Run] = {}

        # job IDs of runs with each label, from every updated run and once
        # loaded from runs in the lookback window
        self.__label_jobs: defaultdict[str, set[str]] = defaultdict(set)
        self.__label_jobs_loaded = False

        # Publisher for run transitions.  Messages are `Message` objects;
        # `state` is none if the run is removed.
        self.publisher = Publisher()

    def __min_timestamp(self) -> Time | None:
        """
        The oldest run timestamp in the lookback window as of now, or None for no limit.
        """
        return None if self.__lookback is None else now() - self.__lookback

    def __query_run_db(self, *args, min_timestamp=None, **kwargs) -> list[Run]:
        """
        Query the run DB.

        :param min_timestamp: Timestamp filter to pass to DB query.
        """
        return self.__run_db.query(*args, min_timestamp=min_timestamp, **kwargs)

    def add(self, run):
        assert run.state == State.new

        timestamp = now()
        run_id = self.__next_run_id_db.get_next_run_id()

        run.run_id = run_id
        run.timestamp = timestamp

        log.debug(f"new run: {run}")
        if run.expected:
            self.__add_expected(run)
        self.update(run, timestamp)
        self.publisher.publish(self.Message(run.run_id, run.inst.job_id, run.inst.args, run.state))

    # FIXME: Remove timestamp.
    def update(self, run: Run, timestamp: Time, *, publish: bool = True) -> None:
        """
        Called when `run` is changed.

        Persists the run if necessary.
        """
        for label in run.meta.get("job", {}).get("labels", ()):
            self.__label_jobs[label].add(run.inst.job_id)

        # Persist the changes, but not for expected runs.
        if not run.expected:
            # the run and its summary are saved together or not at all
            self.__run_db.upsert(run, summary_db=self.__summary_db)
            # run is only in expected dict when it was a regularly scheduled run in the in the "scheduled" state
            self.__pop_expected(run.run_id)

        # mirror active runs so get() returns the shared object
        if run.state in ACTIVE_STATES:
            self.__active_runs[run.run_id] = run
        else:
            self.__active_runs.pop(run.run_id, None)

        # FIXME: Separate transition() so we don't send this on updates.
        if publish:
            self.publisher.publish(
                self.Message(run.run_id, run.inst.job_id, run.inst.args, run.state)
            )

    def remove(self, run_id, *, expected=True):
        """
        Removes run with `run_id`.

        :param expected:
          If true, only an expected run may be removed.
        """
        if not expected:
            raise ValueError("removing unexpected runs not supported")

        run = self.__expected_runs[run_id]
        self.__pop_expected(run_id)
        self.publisher.publish(self.Message(run.run_id, run.inst.job_id, run.inst.args, None))
        return run

    def __add_expected(self, run: Run) -> None:
        """Adds `run` to the expected runs."""
        self.__expected_runs[run.run_id] = run
        self.__job_expected_runs[run.inst.job_id][run.run_id] = run

    def __pop_expected(self, run_id: str) -> None:
        """Removes `run_id` from the expected runs, if it's one."""
        run = self.__expected_runs.pop(run_id, None)
        if run is not None:
            runs = self.__job_expected_runs[run.inst.job_id]
            del runs[run_id]
            if not runs:
                del self.__job_expected_runs[run.inst.job_id]

    def archivable(self, run_id) -> bool:
        """
        :return:
          True if `run_id` is not in the working set, either because it finished, or because it wasn't there to begin
          with.
        """
        try:
            _, run = self.get(run_id)
        except LookupError:
            return True
        else:
            # we still need to report if the run is finished for the internal archive program, which shouldn't archive
            # unfinished runs
            return run.state.finished

    def __contains__(self, run_id):
        if run_id in self.__expected_runs or run_id in self.__active_runs:
            return True
        try:
            self.__run_db.get(run_id)
        except LookupError:
            return False
        else:
            return True

    def get(self, run_id):
        if run_id in self.__expected_runs:
            return now(), self.__expected_runs[run_id]
        if run_id in self.__active_runs:
            return now(), self.__active_runs[run_id]
        run = self.__run_db.get(run_id)
        # Mutation entry points (skip, start, stop_run, mark) all go through
        # get().  If the DB says this run is active, mirror it now so that
        # any subsequent get() during the same active period returns the
        # same object and mutations converge.  Covers the restore-window
        # race where the API can hit an active run before restore's attach.
        if run.state in ACTIVE_STATES:
            self.__active_runs[run_id] = run
        return now(), run

    def attach(self, run):
        """
        Registers `run` as the authoritative in-memory copy for its run_id.

        Used during restore to install a Run object into the active mirror
        without persisting it (the DB row is already there).
        """
        assert run.state in ACTIVE_STATES, (
            f"attach: run {run.run_id} is in state {run.state.name}, not active"
        )
        self.__active_runs[run.run_id] = run

    def get_active_runs(self) -> list[Run]:
        """
        Returns the in-memory runs in active states, including every waiting run.
        """
        return list(self.__active_runs.values())

    def get_expected_runs(self, job_id: str | None = None) -> list[Run]:
        """Returns the expected runs, which are held only in memory, of `job_id` if not none."""
        if job_id is None:
            return list(self.__expected_runs.values())
        return list(self.__job_expected_runs.get(job_id, {}).values())

    # FIXME: Remove `when` from the result; I think we don't use it.
    # FIXME: Remove `since`?
    def query(
        self,
        run_ids=None,
        job_id=None,
        state=None,
        since=None,
        args=None,
        with_args=None,
        limit_lookback=True,
    ):
        """
        :param state:
          Limits results to runs in the specified state(s).
        :param since:
          Return only runs with timestamp >= since. Bounded to the lookback window if limit_lookback=True.
        :param args:
          Limits results to runs with exactly the specified args.
        :param with_args:
          Limits results to runs with the specified args.  Runs may include
          other args not explicitly given.
        :param limit_lookback:
          If True (default), applies lookback window. If False, queries all runs.
          Set to False for condition checks that need to see all active runs.
        """
        in_memory_list, db_kwargs = self.__prepare_query(
            run_ids=run_ids,
            job_id=job_id,
            state=state,
            since=since,
            args=args,
            with_args=with_args,
            limit_lookback=limit_lookback,
        )
        in_memory_ids = {r.run_id for r in in_memory_list}

        db_runs = [r for r in self.__query_run_db(**db_kwargs) if r.run_id not in in_memory_ids]

        return now(), in_memory_list + db_runs

    def __prepare_query(
        self,
        *,
        run_ids,
        job_id,
        state,
        since,
        args,
        with_args,
        limit_lookback,
        schedule_since=None,
        schedule_until=None,
    ):
        """
        Filters the in-memory runs and normalizes the DB filters.

        :return:
          `in_memory_list, db_kwargs` for `RunDB.query` or `RunDB.query_paged`.
        """
        # Look up IDs first so we don't walk or match arguments on unrelated runs.
        if run_ids is None:
            in_memory = itertools.chain(self.get_expected_runs(job_id), self.__active_runs.values())
        else:
            run_ids = set(iterize(run_ids))
            in_memory = (
                runs[i]
                for runs in (self.__expected_runs, self.__active_runs)
                for i in run_ids
                if i in runs
            )

        if job_id is not None:
            in_memory = (r for r in in_memory if r.inst.job_id == job_id)

        if state is not None:
            state = set(to_state(s) for s in iterize(state))
            in_memory = (r for r in in_memory if r.state in state)

        if since is not None:
            since = ora.Time(since)
            in_memory = (r for r in in_memory if r.timestamp >= since)

        # same span filter as the db so in-memory and persisted runs agree
        if schedule_since is not None:
            schedule_since = ora.Time(schedule_since)
        if schedule_until is not None:
            schedule_until = ora.Time(schedule_until)
        if schedule_since is not None or schedule_until is not None:
            in_memory = (
                r for r in in_memory if _in_schedule_span(r, schedule_since, schedule_until)
            )

        # args takes precedence over with_args
        if args is not None:
            args = {str(k): str(v) for k, v in args.items()}
            with_args = None
            in_memory = (r for r in in_memory if r.inst.args == args)

        elif with_args is not None:
            with_args = {str(k): str(v) for k, v in with_args.items()}
            in_memory = (
                r for r in in_memory if all(r.inst.args.get(k) == v for k, v in with_args.items())
            )

        # compute effective min_timestamp for DB query
        lookback_ts = self.__min_timestamp() if limit_lookback else None
        if lookback_ts is not None:
            if since is not None:
                # use the more restrictive of user's since or lookback window
                min_ts = max(lookback_ts, ora.Time(since))
            else:
                # just use lookback window
                min_ts = lookback_ts
        else:
            # no lookback, but respect user's since if provided
            min_ts = ora.Time(since) if since is not None else None

        # the lookback applies to active runs in memory like the db, not to expected runs
        if lookback_ts is not None:
            in_memory = (r for r in in_memory if r.expected or r.timestamp >= lookback_ts)

        # materialize in-memory results so we can filter DB rows to avoid
        # duplicating active runs that are also persisted.
        in_memory_list = list(in_memory)
        db_kwargs = dict(
            run_ids=run_ids,
            job_id=job_id,
            state=state,
            args=args,
            with_args=with_args,
            min_timestamp=min_ts,
        )
        return in_memory_list, db_kwargs

    def get_run_ids(
        self,
        job_id: str,
        *,
        args: dict[str, str] | None = None,
        with_args: dict[str, str] | None = None,
        limit: int,
    ) -> list[str] | None:
        """Returns IDs of `job_id` runs in the DB, not expected ones, or none without the index."""
        if not self.__run_db.has_window_indexes:
            return None
        return self.__run_db.query_run_ids(
            job_id=job_id, args=args, with_args=with_args, limit=limit
        )

    # the db has every run that isn't expected, in its current state, and no expected ones

    def get_briefs(self, run_ids: Iterable[str]) -> list[RunBrief]:
        """Returns briefs of `run_ids` in the DB."""
        return self.__run_db.query_briefs(run_ids)

    def get_unmet(
        self, dependencies: Iterable[tuple[Instance, frozenset[State]]], *, busy: Set[State]
    ) -> set[tuple[Instance, frozenset[State]]]:
        """Returns the instance and states pairs with no run in one of the states or `busy`."""
        dependencies = list(dependencies)
        unmet = self.__run_db.query_unmet(dependencies, busy=busy)
        job_ids = {i.job_id for i, _ in unmet}
        expected = {(r.inst, r.state) for j in job_ids for r in self.get_expected_runs(j)}
        return {
            (i, states) for i, states in unmet if not any((i, s) in expected for s in states | busy)
        }

    def page_briefs(self, job_id: str, *, cursor: str | None, limit: int) -> list[RunBrief]:
        """Returns briefs of up to `limit` DB runs of `job_id` below `cursor`, newest first."""
        max_rowid = None if cursor is None else run_number(cursor)
        return self.__run_db.page_briefs(job_id, max_rowid=max_rowid, limit=limit)

    def get_newest_unexpected(self, inst: Instance, *, busy: Set[State]) -> Run | None:
        """Returns the newest run of `inst` that isn't expected, unless one of those is `busy`."""
        run_id = self.__run_db.get_newest_run_id(inst.job_id, inst.args, busy=busy)
        return None if run_id is None else self.get(run_id)[1]

    def query_page(
        self,
        *,
        run_ids: Iterable[str] | str | None = None,
        job_id: str | None = None,
        state: "State | Iterable[State] | None" = None,
        since: "ora.Time | str | None" = None,
        with_args: dict[str, str] | None = None,
        schedule_since: "ora.Time | str | None" = None,
        schedule_until: "ora.Time | str | None" = None,
        cursor: str | None = None,
        limit: int,
    ) -> tuple[list["Run"], str | None]:
        """
        Returns one page of at most `limit` runs matching the filters, newest
        first, merging the in-memory mirror with the DB and deduping.

        Runs on the event loop; keep `limit` small enough that the DB read plus
        decode stays within the loop's latency budget.

        :param cursor:
          A run_id; the page holds only runs below it.  None starts newest.
        :return:
          `runs, next_cursor` where `runs` holds at most `limit` runs newest
          first and `next_cursor` is the run_id for the next page, or None on
          the last page.
        """
        in_memory_list, db_kwargs = self.__prepare_query(
            run_ids=run_ids,
            job_id=job_id,
            state=state,
            since=since,
            args=None,
            with_args=with_args,
            limit_lookback=True,
            schedule_since=schedule_since,
            schedule_until=schedule_until,
        )
        max_rowid = None if cursor is None else run_number(cursor)
        if max_rowid is not None:
            in_memory_list = [r for r in in_memory_list if run_number(r.run_id) < max_rowid]
        # keep only the newest limit+1 in-memory runs below the cursor
        # if there are that many they fill the page so db rows can't take a slot
        in_memory_list.sort(key=lambda r: run_number(r.run_id), reverse=True)
        in_memory_list = in_memory_list[: limit + 1]
        in_memory_ids = {r.run_id for r in in_memory_list}

        # limit+1 detects a further page, and drop db rows already held in memory
        db_page = [
            r
            for r in self.__run_db.query_paged(
                **db_kwargs,
                schedule_since=schedule_since,
                schedule_until=schedule_until,
                max_rowid=max_rowid,
                limit=limit + 1,
            )
            if r.run_id not in in_memory_ids
        ]

        merged = sorted(in_memory_list + db_page, key=lambda r: run_number(r.run_id), reverse=True)
        page = merged[:limit]
        next_cursor = page[-1].run_id if page and len(merged) > limit else None
        return page, next_cursor

    def summaries(self) -> Iterator[list[str]]:
        """
        Yields run summary messages as json strings in pages of at most
        `SUMMARY_PAGE_SIZE`, with expected runs first.
        """
        from .lib.api import run_to_summary_jso

        # expected (scheduled) runs are only in-memory; emit them first.
        for runs in chunks(list(self.__expected_runs.values()), SUMMARY_PAGE_SIZE):
            yield [
                ujson.dumps({"type": "run_summary", "run_summary": run_to_summary_jso(r)})
                for r in runs
            ]

        yield from self.__summary_db.query(min_timestamp=self.__min_timestamp())

    def batch_start_summaries(self, before: int, limit: int, **filters: Any) -> list[str]:
        """Returns summary messages of the first runs of rerun batches, with no lookback."""
        return self.__summary_db.query_batch_starts(before, limit, **filters)

    def batch_run_ids(self, batch_id: str, since: Time | None = None) -> list[str]:
        """Returns a rerun batch's run IDs changed at or after `since`, by number, with no lookback."""
        return self.__summary_db.query_batch_run_ids(batch_id, since)

    def batch_states(self, batch_id: str) -> list[str]:
        """Returns the state of each run of a rerun batch, with no lookback."""
        return self.__summary_db.query_batch_states(batch_id)

    def expected_summaries(self, job_ids: frozenset[str]) -> list[str]:
        """
        Returns summary messages of expected runs of `job_ids`.
        """
        from .lib.api import run_to_summary_jso

        return [
            ujson.dumps({"type": "run_summary", "run_summary": run_to_summary_jso(r)})
            for r in self.__expected_runs.values()
            if r.inst.job_id in job_ids
        ]

    def job_summaries(self, job_id: str, *, page_size: int) -> Iterator[list[str]]:
        """
        Yields pages of summary messages of `job_id` runs in the lookback
        window, newest run first, excluding expected runs.
        """
        return self.__summary_db.query_job(
            job_id, min_timestamp=self.__min_timestamp(), page_size=page_size
        )

    async def load_label_jobs(self) -> None:
        """
        Loads the job IDs of runs with each label in the lookback window.
        """
        pairs = set()
        for page in self.__summary_db.query_labels(self.__min_timestamp()):
            pairs.update(page)
            await asyncio.sleep(0)
        for job_id, labels in pairs:
            for label in ujson.loads(labels or "[]"):
                self.__label_jobs[label].add(job_id)
        self.__label_jobs_loaded = True

    async def query_window(self, spec: "WindowSpec") -> "RunWindow":
        """
        Returns the `RunWindow` for `WindowSpec` `spec` over expected runs
        and runs in the lookback window.
        """
        from .run_window import query_window

        return await query_window(
            self.__run_db,
            self.__expected_runs,
            spec,
            min_timestamp=self.__min_timestamp(),
            label_jobs=self.__label_jobs if self.__label_jobs_loaded else None,
        )

    def get_summaries(self, run_ids: list[str]) -> list[str]:
        """
        Returns summary messages of `run_ids` in order, skipping unknown runs.
        """
        from .lib.api import run_to_summary_jso

        expected = self.__expected_runs
        payloads = self.__summary_db.get_payloads(r for r in run_ids if r not in expected)
        return [
            ujson.dumps({"type": "run_summary", "run_summary": run_to_summary_jso(expected[r])})
            if r in expected
            else payloads[r]
            for r in run_ids
            if r in expected or r in payloads
        ]

    def count_runs(
        self, *, job_id=None, state=None, args=None, with_args=None, limit_lookback=True
    ):
        """
        Counts runs matching the given filters without deserializing Run objects.

        :param limit_lookback:
          If True (default), applies lookback window. If False, counts all runs.
          Conditions (MaxRunning, SkipDuplicate) should pass limit_lookback=False
          to see every active run, including any that has been running longer than lookback.
        """
        # Note: runs in __active_runs are always persisted in the DB too, so
        # the DB count already reflects them.  Only __expected_runs runs are
        # in-memory-only (scheduled/new, never in the runs table).
        expected = self.get_expected_runs(job_id)
        if state is not None:
            states = set(to_state(s) for s in iterize(state))
            expected = (r for r in expected if r.state in states)
        if args is not None:
            args = {str(k): str(v) for k, v in args.items()}
            expected = (r for r in expected if r.inst.args == args)
        elif with_args is not None:
            with_args = {str(k): str(v) for k, v in with_args.items()}
            expected = (
                r for r in expected if all(r.inst.args.get(k) == v for k, v in with_args.items())
            )

        min_ts = self.__min_timestamp() if limit_lookback else None
        return len(list(expected)) + self.__run_db.count_runs(
            job_id=job_id,
            state=state,
            args=args,
            with_args=with_args,
            min_timestamp=min_ts,
        )

    def get_stats(self):
        # Note: deliberately no DB count here.  Counting runs in the lookback window
        # requires a query over the runs table, which has no index on timestamp and
        # stores wide JSON payloads inline; the scan reads GBs and takes tens of
        # seconds when the page cache is cold.  Since get_stats() runs on the event
        # loop, that blocks all of Apsis.  Report only in-memory counts, which are
        # O(1).  Use count_runs() if you need a run count from the DB.
        # TODO: expose a total run count that doesn't require a DB query on the
        # event loop, e.g. maintained incrementally or sampled off-thread.
        return {
            "num_expected_runs": len(self.__expected_runs),
            "num_active_runs": len(self.__active_runs),
            "publisher": self.publisher.get_stats(),
        }
