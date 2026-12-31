import asyncio
from collections import Counter
from collections.abc import Iterator, Mapping, Sequence, Set
import contextlib
from functools import partial
import gc
import itertools
import logging
import math
from mmap import PAGESIZE
from ora import now, Time
import re
import resource
import sys
import traceback
from typing import Any
import ujson

from . import procstar
from .actions import Action
from .cond.base import PolledCondition, RunStoreCondition, NonmonotonicRunStoreCondition
from .cond.dependency import PinnedDependency, get_pins, pin
from .downstream import (
    BUSY_STATES,
    MAX_TREE_BUILDS,
    PAGE_RUNS,
    Batch,
    Node,
    Tree,
    TreeRun,
    get_upstream,
    get_creation_order,
    get_left_out,
    get_tree,
)
from .exc import SchemaError
from .host_group import config_host_groups
from .jobs import Jobs, load_jobs_dir, diff_jobs_dirs
from .lib.api import run_to_summary_jso
from .lib.asyn import TaskGroup, Publisher, KeyPublisher, wait_for
from .lib.itr import chunks
from .lib.parse import nparse_duration
from .lib.py import get_cfg, more_gc_stats
from .lib.sys import to_signal
from .output import OutputStore
from .program.base import _InternalProgram, Program
from .program.base import Output, OutputMetadata
from .rerun_changes import META_KEY, apply_changes, describe_changes
from . import runs
from .run_log import RunLog
from .run_snapshot import snapshot_run
from .running import _process_updates
from .runs import Instance, Run, RunStore, RunError, MissingArgumentError, ExtraArgumentError
from .runs import validate_args, bind, run_number
from .scheduled import ScheduledRuns
from .scheduler import Scheduler, get_insts_to_schedule
from .service import messages
from .states import State

log = logging.getLogger(__name__)

# only plain numbers that fit sqlite, so not b04
BATCH_ID_REGEX = re.compile(r"b([1-9][0-9]{0,17})")

# -------------------------------------------------------------------------------


def by_user(msg: str, user: str | None) -> str:
    """
    Returns `msg` with " by `user`" appended, or unchanged if `user` is none.
    """
    return msg if user is None else f"{msg} by {user}"


class Apsis:
    """
    The gestalt scheduling application.

    Responsible for:

    - Assembling subcomponents:
      - job repo
      - persistent database
      - scheduler
      - scheduled

    - Managing run transitions:
      - handing runs from one component to the next
      - applying and persisting transitions

    - Exposing a high-level API for user run operations

    """

    def __init__(self, cfg, jobs, db):
        self.__start_time = now()

        # False while starting, set to true once up and running.
        self.running_flag = asyncio.Event()

        # Set up groups of tasks, starting with the general group.
        self.__tasks = TaskGroup(log)
        # One task for each waiting run.
        self.__wait_tasks = TaskGroup(log)
        # One task for each starting/running run.
        self.__run_tasks = TaskGroup(log)
        # One task for each stopping run.
        self.__stopping_tasks = TaskGroup(log)
        # One task for each running action.
        self.__action_tasks = TaskGroup(log)
        # one task for each rerun batch being created
        self.__batch_tasks = TaskGroup(log)
        # Running program instances, keyed by run_id. Not persisted to DB.
        self._running_programs = {}
        # limits the downstream trees being built at once
        self.__tree_builds = asyncio.Semaphore(MAX_TREE_BUILDS)
        # the batch, being built or created, that holds each instance it's rerunning
        self.__being_rerun: dict[Instance, Batch] = {}
        # ids of the rerun batches whose runs are being created
        self.__creating: set[str] = set()

        self.cfg = cfg
        # FIXME: This should go in `apsis.config.config_globals` or similar.
        config_host_groups(cfg)
        self.__db = db
        if not db.run_summary_db.has_batch_index:
            log.warning("rerun batches are off until scripts/migrate-db.py is run")

        # Publisher for summary updates.
        self.summary_publisher = Publisher()
        # Publisher for per-run updates.
        self.run_update_publisher = KeyPublisher()
        # Publisher for output data updates.
        self.output_update_publisher = KeyPublisher()

        self.run_log = RunLog(self.__db.run_log_db, self.run_update_publisher)
        self.jobs = Jobs(jobs, db.job_db)

        # Actions applied to all runs.
        self.__actions = [Action.from_jso(o) for o in cfg["actions"]]

        self.run_store = RunStore(db, lookback=get_lookback(cfg))

        self.outputs = OutputStore(db.output_db)

        # Continue scheduling from the last time we handled scheduled jobs.
        # FIXME: Rename: schedule horizon?
        stop_time = db.clock_db.get_time()
        self.scheduler = Scheduler(
            cfg,
            self.jobs,
            # All runs scheduled by the scheduler are expected.
            partial(self.schedule, expected=True),
            stop_time,
        )

        self.scheduled = ScheduledRuns(db.clock_db, self.scheduler.get_scheduler_time, self._wait)

        # Values to build stats for the async check loop.
        self._latency_values = []

        # False while starting, set to true once up and running.
        self.running_flag = asyncio.Event()

    async def restore(self):
        """
        Restores scheduled, waiting, and running runs from DB.
        """
        try:
            log.info("restoring")

            # Restore scheduled runs from DB.
            log.info("restoring scheduled runs")
            _, scheduled_runs = self.run_store.query(state=State.scheduled, limit_lookback=False)
            for run in scheduled_runs:
                assert not run.expected
                time = run.times["schedule"]
                self.run_log.record(run, "restored")
                self.__refresh_restored(run)
                await self.scheduled.schedule(time, run)

            # Restore waiting runs from DB.
            log.info("restoring waiting runs")
            _, waiting_runs = self.run_store.query(state=State.waiting, limit_lookback=False)
            for run in waiting_runs:
                assert not run.expected
                # install as the authoritative in-memory Run so subsequent
                # get()s and mutations converge on this object.
                self.run_store.attach(run)
                self.run_log.record(run, "restored")
                self.__refresh_restored(run)
                self._wait(run)

            # If a run is starting in the DB, we can't know if it actually
            # started or not, so mark it as error.
            log.info("processing starting runs")
            _, starting_runs = self.run_store.query(state=State.starting, limit_lookback=False)
            for run in starting_runs:
                self.run_store.attach(run)
                msg = "restored starting: might have started"
                self.run_log.record(run, msg)
                self._transition(run, State.error, reason=msg)

            # Reconnect to running runs.
            _, running_runs = self.run_store.query(state=State.running, limit_lookback=False)
            log.info("reconnecting running runs")
            for run in running_runs:
                self.run_store.attach(run)
                try:
                    self.__reconnect(run)
                except Exception:
                    msg = "restored running: reconnect failed"
                    self.run_log.exc(run, msg)
                    self._transition(run, State.error, reason=msg)

            # If a run is stopping in the DB, we can't know if it stopped or
            # not, so mark it as error.  Otherwise it stays visible to
            # conditions forever.
            log.info("processing stopping runs")
            _, stopping_runs = self.run_store.query(state=State.stopping, limit_lookback=False)
            for run in stopping_runs:
                self.run_store.attach(run)
                msg = "restored stopping: might have stopped"
                self.run_log.record(run, msg)
                self._transition(run, State.error, reason=msg)

            log.info("restoring done")

        except Exception:
            log.critical("restore failed", exc_info=True)
            raise SystemExit(1)

    # FIXME: Rename to start?
    def start_loops(self):
        # Start a loop to monitor the async event loop.
        self.__tasks.add("check_async", self.__check_async())

        self.__tasks.add("load_label_jobs", self.run_store.load_label_jobs())

        # Set up the scheduler.
        log.info("starting scheduler loop")
        self.__tasks.add("scheduler_loop", self.scheduler.loop())

        # Set up the manager for scheduled tasks.
        log.info("starting scheduled loop")
        self.__tasks.add("scheduled_loop", self.scheduled.loop())

        # Start the Procstar agent server, if enabled.
        procstar_cfg = self.cfg.get("procstar", {}).get("agent", {})
        if procstar_cfg.get("enable", False):
            log.info("starting procstar server")
            run_agent_server = procstar.start_agent_server(procstar_cfg)
            self.__tasks.add("agent_conn", procstar.agent_conn(self))
            self.__tasks.add("agent_server", run_agent_server)

        # We're running now.
        self.running_flag.set()

    def _wait(self, run):
        """
        Starts waiting for `run`.
        """
        if len(run.conds) == 0:
            # No conditions to wait for.  Start immediately.
            self._start(run)
            return

        # Make sure the run is waiting.
        if run.state != State.waiting:
            self.run_log.record(run, "waiting")
            self._transition(run, State.waiting)

        timeout = self.cfg.get("waiting", {}).get("max_time", None)

        # Start the waiting task.
        self.__wait_tasks.add(run.run_id, _wait_loop(self, run, timeout))

    def _start(self, run):
        """
        Starts a run.

        Runs the run's program in a task added to `__run_tasks`.
        """
        assert run.run_id not in self._running_programs
        # Start the run by running its program.
        self.run_log.record(run, "starting")
        self._transition(run, State.starting)
        # Call the program.  This produces an async iterator of updates.
        running = run.program.run(
            run.run_id,
            self if isinstance(run.program, _InternalProgram) else self.cfg,
        )
        running.args = run.inst.args
        running.job_id = run.inst.job_id
        self._running_programs[run.run_id] = running
        # Start a task to process updates from the program.
        run_task = _process_updates(self, run)
        self.__run_tasks.add(run.run_id, run_task)

    def __reconnect(self, run):
        """
        Reconnects to a running run.

        Finishes running the run's program in a task added to `__run_tasks`.
        """
        # FIXME: Reconnect starting or stopping programs?
        assert run.state == State.running
        assert run.run_state is not None
        assert run.run_id not in self._running_programs
        self.run_log.record(run, "reconnecting")
        # Connect to the program.  This produces an async iterator of updates.
        self._running_programs[run.run_id] = run.program.connect(
            run.run_id,
            run.run_state,
            self if isinstance(run.program, _InternalProgram) else self.cfg,
        )
        # Start a task to process updates from the program.
        run_task = _process_updates(self, run)
        self.__run_tasks.add(run.run_id, run_task)

    def __start_actions(self, run):
        """
        Starts configured actions on `run` as tasks.
        """
        # Find actions attached to the job.
        actions = [] if run.actions is None else list(run.actions)
        # Include actions configured globally for all runs.
        actions += self.__actions

        # Check conditions on actions.
        actions = [a for a in actions if a.condition is None or a.condition(run)]

        if len(actions) == 0:
            # Nothing to do.
            return

        async def wrap(run, snapshot, action):
            """
            Wrapper to handle exceptions from an action.

            Since these are run as background tasks, we don't transition the
            run to error if an action fails.
            """
            try:
                await action(self, snapshot)
            except Exception:
                self.run_log.exc(run, "action")

        # The actions run in tasks and the run may transition again soon, so
        # hand the actions a snapshot instead.
        snapshot = snapshot_run(self, run)

        for action in actions:
            key = (id(action), run.run_id, run.state)
            self.__action_tasks.add(key, wrap(run, snapshot, action))

    # --- Internal API ---------------------------------------------------------

    def _run_exc(self, run, *, message=None):
        """
        Transitions `run` to error, with the current exception attached.
        """
        self.run_log.exc(run, message)

        if run.state == State.error:
            # Already hit another error...
            return

        exc_type, exc, _ = sys.exc_info()
        reason = message
        if exc_type is not None:
            # Attach the exception traceback as run output.
            if issubclass(exc_type, RuntimeError):
                msg = str(exc).encode()
            else:
                msg = traceback.format_exc().encode()
            output = Output(OutputMetadata("output", len(msg), content_type="text/plain"), msg)
            # FIXME: For now, use the name "output" as this is the only one
            # the UIs render.  In the future, change to "traceback".
            self._update_output_data(run, {"output": output}, persist=True)
            # fall back to the exception when no context was given
            if reason is None:
                reason = str(exc) or exc_type.__name__

        self._transition(run, State.error, reason=reason, force=True, times={"error": now()})

    # FIXME: persist is a hack.
    def _update_metadata(self, run, meta):
        """
        Updates run metadata, without transitioning.
        """
        assert run.state in {State.starting, State.running, State.stopping}

        if meta is None or len(meta) == 0:
            return

        run.meta.update(meta)
        # Persist the new state.
        self.run_store.update(run, now())
        # Publish to run update subscribers.
        self.run_update_publisher.publish(run.run_id, {"meta": run.meta})

    def _update_output_data(self, run, outputs, persist):
        """
        Updates output data, without transitioning.

        :param persist:
          If true, write through to database; else cache in memory.
        """
        run_id = run.run_id

        # Persist outputs.
        write = self.outputs.write_through if persist else self.outputs.write
        for output_id, output in outputs.items():
            write(run_id, output_id, output)

        # Publish to run update subscribers.
        if run_id in self.run_update_publisher:
            msg = {i: o.metadata.to_jso() for i, o in outputs.items()}
            self.run_update_publisher.publish(run_id, {"outputs": msg})

        # Publish to output update subscribers.
        if run_id in self.output_update_publisher:
            for output_id, output in outputs.items():
                self.output_update_publisher.publish(run_id, output)

    def _transition(
        self, run: Run, state: State, *, meta: dict = {}, reason: str | None = None, **kw_args
    ):
        """
        Transitions `run` to `state`, updating it with `kw_args`.

        :param meta:
          Metadata updates.  Sets or replaces run metadata keys from this
          mapping.
        :param reason:
          Human-readable reason for the transition, recorded as
          meta["state_reason"] so snapshots and actions can show it.  A
          later transition with no reason clears it.
        """
        time = now()
        run_id = run.run_id

        # stash the reason so snapshots and actions can show it
        if reason is not None:
            meta = {**meta, "state_reason": str(reason)}
        elif "state_reason" in run.meta:
            meta = {**meta, "state_reason": None}

        # A run is no longer expected once it is no longer scheduled.
        if run.expected and state not in {State.new, State.scheduled}:
            self.__db.run_log_db.flush(run.run_id)
            run.expected = False

        # Transition the run object.
        run._transition(time, state, meta=meta, **kw_args)
        # Persist the new state.
        self.run_store.update(run, time)

        # Publish to run update subscribers.
        if run_id in self.run_update_publisher:
            msg = {"run": run_to_summary_jso(run)}
            if len(meta) > 0:
                msg["meta"] = run.meta
            self.run_update_publisher.publish(run_id, msg)
        # Publish to summary subscribers.
        self.summary_publisher.publish(messages.make_run_transition(run))
        # If the run is finished, close the output update publisher.
        if state.finished:
            self.output_update_publisher.close(run_id)

        self.__start_actions(run)

    def _validate_run(self, run):
        """
        :raise RuntimeError:
          `run` is invalid.
        """
        # The job ID must be valid.
        job = self.jobs.get_job(run.inst.job_id)

        # Args must match job params.
        args = frozenset(run.inst.args)
        missing, extra = job.params - args, args - job.params
        if missing:
            raise MissingArgumentError(run, *missing)
        if extra:
            raise ExtraArgumentError(run, *extra)

        return job

    # FIXME: Why is this here?
    def _propagate_args(self, old_args, inst):
        job = self.jobs.get_job(inst.job_id)
        args = runs.propagate_args(old_args, job, inst.args)
        return runs.Instance(inst.job_id, args)

    # --- API ------------------------------------------------------------------

    # FIXME: Move the API elsewhere.

    async def schedule(
        self,
        time,
        inst,
        *,
        expected=False,
        stop_time=None,
        meta: dict | None = None,
        user: str | None = None,
        pins: Mapping[Instance, str] | None = None,
    ):
        """
        Creates and schedules a new run.

        This is the only way to add a new run to the scheduler instance.

        :param time:
          The schedule time at which to run the run.  If `None`, the run
          is run now, instead of scheduled.
        :param stop_time:
          If not none, time at which to stop the program.
        :param meta:
          Initial run metadata.
        :param user:
          If not none, user who scheduled the run, recorded in the run log.
        :param pins:
          Run ID to wait on for each upstream instance to pin.
        :return:
          The run, either scheduled or error.
        """
        if time == "now":
            time = None
        if time is None:
            times = {"schedule": now()}
        else:
            time = Time(time)
            times = {"schedule": time}

        # Create the run and add it to the run store, which assigns it a run ID
        # and persists it.
        run = Run(inst, expected=expected)
        run.meta.update(meta or {})
        # runs that fail to validate or bind keep their schedule time
        run.times["schedule"] = times["schedule"]
        self.run_store.add(run)

        # Check that the run is valid and get it ready.
        try:
            self.__bind(run, pins or {})
            # Add the stop time, if any.
            if stop_time is not None:
                times["stop"] = stop_time
        except Exception as exc:
            if user is not None:
                self.run_log.record(run, f"created by {user}")
            self._run_exc(run, message=str(exc))
            return run

        # Transition to scheduled.
        msg = f"scheduled: {'now' if time is None else time}"
        self.run_log.record(run, by_user(msg, user))
        if stop_time is not None:
            self.run_log.record(run, f"stop time: {stop_time}")

        self._transition(run, State.scheduled, times=times)

        if time is None:
            # Transition immediately to wait.
            self._wait(run)
        else:
            # Schedule for the future.
            await self.scheduled.schedule(time, run)

        return run

    @contextlib.contextmanager
    def __rescheduled_on_error(self, run: Run) -> Iterator[None]:
        """Reschedules scheduled `run` as it was if the block raises before storing a new state."""
        names = ("expected", "state", "timestamp", "message", "run_state")
        before = {n: getattr(run, n) for n in names}
        before |= {"times": dict(run.times), "meta": dict(run.meta)}
        try:
            yield
        except Exception:
            # the run object changes before the write, so ask the db what it has
            try:
                state = self.__db.run_db.get(run.run_id).state
            except LookupError:
                # an expected run isn't stored while it's scheduled
                state = State.scheduled
            if state == State.scheduled:
                for name, value in before.items():
                    setattr(run, name, value)
                self.scheduled.schedule_at(run.times["schedule"], run)
            raise

    async def skip(self, run, *, user: str | None = None):
        """
        Skips a scheduled or waiting run.

        Unschedules the run and sets it to the skipped state.
        """
        if run.state == State.scheduled:
            if not self.scheduled.unschedule(run):
                raise RunError(f"can't skip {run.run_id}, it isn't on the schedule")

        elif run.state == State.waiting:
            # Cancel the waiting task.
            await self.__cancel_wait(run, "skip")

        else:
            raise RunError(f"can't skip {run.run_id} in state {run.state.name}")

        with self.__rescheduled_on_error(run):
            self.run_log.info(run, by_user("skipped", user))
            self._transition(run, State.skipped)

    async def start(self, run, *, user: str | None = None):
        """
        Immediately starts a scheduled or waiting run.
        """
        by = "override" if user is None else user
        if run.state == State.scheduled:
            if not self.scheduled.unschedule(run):
                raise RunError(f"can't start {run.run_id}, it isn't on the schedule")
            with self.__rescheduled_on_error(run):
                self.run_log.info(run, f"scheduled run started by {by}")
                self._wait(run)

        elif run.state == State.waiting:
            # Cancel the waiting task.  It will remove itself when done.
            await self.__cancel_wait(run, "start")
            self.run_log.info(run, f"waiting run started by {by}")
            # Start the run.
            self._start(run)

        else:
            raise RunError(f"can't start {run.run_id} in state {run.state.name}")

    def get_job_program(self, run: Run) -> Program:
        """Returns the program the job of `run` binds now, without changes, or raises RunError."""
        try:
            return self.__bind_copy(run, {}, {}).program
        except Exception as exc:
            raise RunError(f"can't bind the job of {run.run_id}: {exc}") from exc

    async def refresh(self, run: Run) -> None:
        """
        Rebinds a scheduled or waiting run to the current config of its job.

        :raise RunError:
          The run isn't scheduled or waiting, or its job's current config
          doesn't bind for it.
        """
        if run.state not in {State.scheduled, State.waiting}:
            raise RunError(f"can't refresh {run.run_id} in state {run.state.name}")
        if not self.__differs(run, self.__rebind(run)):
            return

        if run.state == State.waiting:
            await self.__cancel_wait(run, "refresh")
            # the run now has no wait task until the finally below starts one.
            # don't await anything in between, since a caller cancelled there
            # would leave the run waiting forever with nothing checking it
        elif not self.scheduled.unschedule(run):
            raise RunError(f"can't refresh {run.run_id}, it isn't on the schedule")

        try:
            # bind again against the jobs loaded now
            self.__set_config(run, self.__rebind(run))
        finally:
            if run.state == State.waiting:
                self._wait(run)
            else:
                await self.scheduled.schedule(run.times["schedule"], run)

    def __refresh_restored(self, run: Run) -> None:
        """
        Rebinds a run restored from the DB to the current config of its job.
        """
        try:
            fresh = self.__rebind(run)
        except RunError as exc:
            self.run_log.info(run, str(exc))
        else:
            if self.__differs(run, fresh):
                self.__set_config(run, fresh)

    def __differs(self, run: Run, fresh: Run) -> bool:
        """
        Returns whether `fresh` is bound to different config than `run`.
        """
        return (fresh.program, fresh.conds, fresh.actions, fresh.meta["job"]) != (
            run.program,
            run.conds,
            run.actions,
            run.meta.get("job"),
        )

    def __set_config(self, run: Run, fresh: Run) -> None:
        """
        Gives `run` the program, conditions, actions, and job labels of `fresh`.
        """
        run.program = fresh.program
        run.conds = fresh.conds
        run.actions = fresh.actions
        run.meta["job"] = fresh.meta["job"]
        if "rerun_batch" in fresh.meta:
            run.meta["rerun_batch"] = fresh.meta["rerun_batch"]
        self.run_store.update(run, now())
        self.summary_publisher.publish(messages.make_run_transition(run))
        self.run_log.info(run, "refreshed from job config")

    def __rebind(self, run: Run) -> Run:
        """
        Returns a new run like `run`, bound to the current config of its job.

        :raise RunError:
          The job's current config doesn't bind for `run`.
        """
        meta = {META_KEY: run.meta[META_KEY]} if META_KEY in run.meta else {}
        if "rerun_batch" in run.meta:
            # a copy, since binding records what's pinned in it
            meta["rerun_batch"] = dict(run.meta["rerun_batch"])
        try:
            return self.__bind_copy(run, get_pins(run.conds), meta)
        except Exception as exc:
            raise RunError(f"can't refresh {run.run_id}: {exc}") from exc

    def __bind_copy(self, run: TreeRun, pins: Mapping[Instance, str], meta: dict) -> Run:
        """Returns a new run with the instance and ID of `run`, given `meta` and bound."""
        fresh = Run(run.inst)
        fresh.run_id = run.run_id
        fresh.meta.update(meta)
        self.__bind(fresh, pins)
        return fresh

    def __bind(self, run: Run, pins: Mapping[Instance, str]) -> None:
        """
        Binds `run` to the current config of its job, pins its dependencies on
        the instances in `pins`, attaches the job's labels, and applies the
        changes it records.
        """
        # off the run until applied, so one that fails to bind has no record
        changes = run.meta.pop(META_KEY, None)
        job = self.jobs.get_job(run.inst.job_id)
        validate_args(run, job.params)
        bind(run, job, self.jobs)
        run.conds = pin(run.conds, pins)
        if batch := run.meta.get("rerun_batch"):
            batch.pop("pinned", None)
            if waits := get_pins(run.conds):
                batch["pinned"] = list(waits.values())
        run.meta["job"] = {"labels": job.meta.get("labels", [])}
        apply_changes(run, changes)

    async def __cancel_wait(self, run: Run, operation: str) -> None:
        """
        Cancels the waiting task of `run`, including one restarted by a
        concurrent refresh while cancelling.

        :raise RunError:
          A concurrent operation moved the run out of waiting.
        """
        while run.run_id in self.__wait_tasks:
            await self.__wait_tasks.cancel(run.run_id)
        # don't await anything after the loop, so the caller can't be cancelled
        # between the wait ending and what it does with the run next
        if run.state != State.waiting:
            raise RunError(f"can't {operation} {run.run_id} in state {run.state.name}")

    async def mark(self, run, state, *, user: str | None = None):
        """
        Transitions a run to a different finished `state`.

        :param run:
          Run, in a finished state.
        :param state:
          A different finished state.
        """
        if not state.finished:
            raise RunError(f"can't mark {run.run_id} to state {state.name}")
        elif not run.state.finished:
            raise RunError(f"can't mark {run.run_id} in state {run.state.name}")
        elif state == run.state:
            raise RunError(f"run {run.run_id} already in state {state.name}")
        else:
            msg = by_user(f"marked as {state.name}", user)
            self._transition(run, state, force=True, reason=msg)
            self.run_log.info(run, msg)

    def get_run_log(self, run_id):
        """
        Returns the run log for a run.
        """
        # Make sure the run ID is valid.
        self.run_store.get(run_id)
        return self.__db.run_log_db.query(run_id=run_id)

    async def get_downstream_tree(self, run: Run) -> Tree:
        """Builds the downstream tree of `run` once a tree build is free."""
        async with self.__tree_builds:
            return await get_tree(self.run_store, self.jobs, self.cfg, run)

    async def rerun(
        self,
        run: Run,
        *,
        time: Time | str | None = None,
        meta: dict | None = None,
        user: str | None = None,
        pins: Mapping[Instance, str] | None = None,
        changes: dict | None = None,
    ) -> Run:
        """
        Creates a rerun of `run`.

        :param time:
          The time at which to schedule the rerun.  If `None`, runs the rerun
          immediately.
        :param meta:
          Initial metadata for the rerun.
        :param pins:
          Run ID to wait on for each upstream instance to pin.
        :param changes:
          If not none, record from `check_changes` of what to change.
        """
        # Create the new run.
        log.info(f"rerun: {run.run_id} at {time or 'now'}")
        if changes is not None:
            meta = (meta or {}) | {META_KEY: changes}
        new_run = await self.schedule(
            time, run.inst, stop_time=run.times.get("stop", None), meta=meta, user=user, pins=pins
        )
        msg = f"scheduled as rerun of {run.run_id}"
        # a run that failed to bind has no record
        if changes is not None and META_KEY in new_run.meta:
            msg += describe_changes(changes)
        self.run_log.info(new_run, by_user(msg, user))
        return new_run

    def __check_batch_index(self) -> None:
        """Raises `RunError` if the database lacks the indexes that rerun batches read."""
        if not self.__db.run_summary_db.has_batch_index:
            raise RunError("rerun batches need the database migrated with scripts/migrate-db.py")

    def __get_busy(self, inst: Instance) -> list[Run]:
        """Returns the unfinished runs of `inst` that keep it from being rerun."""
        # the db has all of these, memory lacks some scheduled ones
        _, runs = self.run_store.query(
            job_id=inst.job_id, args=inst.args, state=BUSY_STATES, limit_lookback=False
        )
        # not counting runs the scheduler has only scheduled
        return [r for r in runs if not r.expected]

    def __get_refusal(self, run: Run, batch: Batch) -> RunError | None:
        """Returns why `run` can't be rerun with downstream runs as `batch`, or none."""
        busy = self.__get_busy(run.inst)
        if run.state in BUSY_STATES:
            busy.append(run)
        if busy:
            newest = max(busy, key=lambda r: run_number(r.run_id))
            if in_batch := newest.meta.get("rerun_batch"):
                msg = f"is already being rerun in rerun batch {in_batch['id']}"
            else:
                msg = f"has a run in flight, {newest.run_id}"
            return RunError(f"{run.inst} {msg}")
        if (holder := self.__being_rerun.get(run.inst, batch)) is batch:
            return None
        in_batch = "" if holder.batch_id is None else f" in rerun batch {holder.batch_id}"
        return RunError(f"{run.inst} is already being rerun{in_batch}")

    def __release(self, batch: Batch) -> None:
        """Lets other batches rerun the instances that `batch` holds."""
        for inst in [i for i, b in self.__being_rerun.items() if b is batch]:
            del self.__being_rerun[inst]

    async def __add_current_parents(self, nodes: Sequence[Node]) -> None:
        """Adds to the parents of each of `nodes` the others that its current job depends on."""
        insts = {n.inst for n in nodes}
        for page in chunks(nodes, PAGE_RUNS):
            for node in page:
                try:
                    fresh = self.__bind_copy(node.runs[-1], {}, {})
                except Exception:
                    # it keeps its old parents and creating its run says what's wrong
                    continue
                node.parents += sorted((get_upstream([fresh]) & insts) - {node.inst, *node.parents})
            # don't stall the scheduler on a large batch
            await asyncio.sleep(0)

    async def rerun_batch(
        self,
        run: Run,
        choice: str,
        *,
        include: Set[Instance] | None = None,
        rerun_root: bool = True,
        user: str | None = None,
        changes: dict | None = None,
    ) -> Batch:
        """
        Reruns `run` and the downstream instances a `choice` rerun includes,
        each new run waiting on the new runs upstream of it.

        Returns once the batch has its ID, while its task goes on creating runs.

        :param include:
          The only downstream instances that may be rerun, or `None` for all.
        :param rerun_root:
          If false, rerun only the downstream instances.
        :param changes:
          If not none, record from `check_changes` of what to change on `run` only.
        :raise RunError:
          No runs were created.
        """
        self.__check_batch_index()
        batch = Batch()
        # refuse before building a tree, creating the batch checks again
        if refusal := self.__get_refusal(run, batch):
            raise refusal
        self.__being_rerun[run.inst] = batch
        try:
            tree = await self.get_downstream_tree(run)
            root, *downstream = tree.nodes
            excluded = set() if include is None else {n.inst for n in downstream} - include
            left_out = get_left_out(tree.nodes, choice, excluded)
            included = [n for n in downstream if n.inst not in left_out]
            # an expected run may start while creating, which mustn't change how nodes are judged
            for node in included:
                node.runs = [r for r in node.runs if not r.expected]
            await self.__add_current_parents(included)
            # again since the added parents may make cycles
            left_out = get_left_out(tree.nodes, choice, excluded)
            cycled = {n.inst for n in included if n.inst in left_out}
            # the root goes first even if it depends on itself
            order = [root] if rerun_root else []
            order += get_creation_order([n for n in included if n.inst not in cycled])

            # named but left out or not in the tree, and any the current jobs put in a cycle
            batch.planned = len(order)
            batch.changed = sorted((include or set()) - {n.inst for n in order} | cycled)
            # hold what it'll create, also from a batch that's still building its tree
            for node in order:
                if (holder := self.__being_rerun.get(node.inst)) is None or not holder.planned:
                    self.__being_rerun[node.inst] = batch
            if not rerun_root and self.__being_rerun.get(run.inst) is batch:
                # it reruns only what's below, so another batch may rerun the root
                del self.__being_rerun[run.inst]
            # done once the first run is saved with the header
            started = asyncio.get_running_loop().create_future()
            # a task of its own, which carries on if the caller is cancelled
            task = self.__batch_tasks.add(
                f"rerun batch of {run.run_id} {id(batch)}",
                self.__create_batch(batch, started, run, choice, tree.nodes, order, user, changes),
            )
        except BaseException:
            self.__release(batch)
            raise
        task.add_done_callback(lambda _: self.__release(batch))
        # unlike awaiting them, this cancels neither if the caller is cancelled
        await asyncio.wait({task, started}, return_when=asyncio.FIRST_COMPLETED)
        if not started.done():
            if refusal := task.result():
                raise refusal
            raise RunError(f"nothing to rerun downstream of {run.run_id}")
        return batch

    def is_creating(self, batch_id: str) -> bool:
        """Returns whether runs of rerun batch `batch_id` are still being created."""
        return batch_id in self.__creating

    async def __create_batch(
        self,
        batch: Batch,
        started: asyncio.Future,
        run: Run,
        choice: str,
        nodes: Sequence[Node],
        order: Sequence[Node],
        user: str | None,
        changes: dict | None,
    ) -> RunError | None:
        """Creates the runs of `batch` for the nodes in `order`, or returns why it won't."""
        root = nodes[0]
        # a refusal is returned since the task group logs what a task raises
        if (not order or order[0] is not root) and (refusal := self.__get_refusal(run, batch)):
            return refusal
        created = {}
        # empty until an instance is left alone
        left_out = {}
        try:
            for node in order:
                # don't stall the scheduler on a large batch
                await asyncio.sleep(0)
                if node.inst in left_out:
                    # it needs a parent that was left alone
                    batch.changed.append(node.inst)
                    continue
                if node is root:
                    # don't await between this check and creating the run
                    if refusal := self.__get_refusal(run, batch):
                        return refusal
                    prior = run
                else:
                    try:
                        prior = self.run_store.get_newest_unexpected(node.inst, busy=BUSY_STATES)
                    except (LookupError, SchemaError):
                        # a stored run that can't be read
                        prior = None
                    # leave alone an instance another batch holds, with an unfinished run, or
                    # whose newest run isn't the one in the tree, not counting expected runs
                    if (
                        self.__being_rerun.get(node.inst, batch) is not batch
                        or prior is None
                        or prior.run_id != node.newest_unexpected.run_id
                    ):
                        batch.changed.append(node.inst)
                        # named exclusions can't affect order, so what's changed is enough
                        left_out = get_left_out(nodes, choice, set(batch.changed))
                        continue

                meta = {"rerun_batch": {"id": batch.batch_id}} if batch.run_ids else {}
                new_run = await self.rerun(
                    prior,
                    meta=meta,
                    user=user,
                    pins=created,
                    changes=changes if node is root else None,
                )
                created[node.inst] = new_run.run_id
                batch.run_ids.append(new_run.run_id)
                if batch.batch_id is None:
                    # the first run's number names the batch and it keeps the header
                    batch.batch_id = f"b{run_number(new_run.run_id)}"
                    self.__creating.add(batch.batch_id)
                    self.run_log.info(run, by_user(f"started rerun batch {batch.batch_id}", user))
                    new_run.meta["rerun_batch"] = {
                        "id": batch.batch_id,
                        "user": user,
                        "time": str(now()),
                        "run_id": run.run_id,
                        "job_id": run.inst.job_id,
                        "args": run.inst.args,
                        "choice": choice,
                        "planned": batch.planned,
                    }
                    # only the header changed, which nothing waiting on the instance reads
                    self.run_store.update(new_run, now(), publish=False)
                    # the first run was published before it had the header
                    self.summary_publisher.publish(messages.make_run_transition(new_run))
                    started.set_result(None)

                waits = list(get_pins(new_run.conds).values())
                msg = f"in rerun batch {batch.batch_id}"
                if waits:
                    msg += f", waits on {', '.join(waits)}"
                self.run_log.info(new_run, msg)
        finally:
            self.__creating.discard(batch.batch_id)
            if batch.run_ids:
                _, first = self.run_store.get(batch.run_ids[0])
                for inst in batch.changed:
                    self.run_log.info(first, f"not rerunning {inst}, it can't be rerun now")
                done = {*created, *batch.changed}
                if missed := ", ".join(str(n.inst) for n in order if n.inst not in done):
                    msg = f"rerun batch {batch.batch_id} stopped part way, without {missed}"
                    self.run_log.info(first, msg)
        # saved only once creation has run to its end, so a batch without it was cut off
        if batch.run_ids:
            _, first = self.run_store.get(batch.run_ids[0])
            first.meta["rerun_batch"]["changed"] = batch.changed_to_jso()
            self.run_store.update(first, now(), publish=False)

    def __get_batch_header(self, batch_id: str) -> dict:
        """Returns the header of rerun batch `batch_id`, raising `LookupError` if there is none."""
        match = BATCH_ID_REGEX.fullmatch(batch_id)
        if match is None:
            raise LookupError(f"no rerun batch {batch_id}")
        try:
            # the first run's number is in the id
            _, first = self.run_store.get(f"r{match[1]}")
        except SchemaError as exc:
            raise RunError(f"can't read rerun batch {batch_id}: {exc}") from exc
        header = first.meta.get("rerun_batch", {})
        if header.get("id") != batch_id:
            raise LookupError(f"no rerun batch {batch_id}")
        return header

    def get_batch(self, batch_id: str, since: Time | None = None) -> dict:
        """Returns rerun batch `batch_id`, with just the runs changed since `since` if not none."""
        self.__check_batch_index()
        header = self.__get_batch_header(batch_id)
        # taken before the runs are read, so one that changes later is at or after it
        as_of = now()
        summaries = self.run_store.get_summaries(self.run_store.batch_run_ids(batch_id, since))
        runs = [ujson.loads(s)["run_summary"] for s in summaries]
        for r in runs:
            # an old first run has run_ids, and there pinned maps other runs
            old = "run_ids" in r["rerun_batch"]
            r["pinned"] = [] if old else r["rerun_batch"].get("pinned", [])
        creating = self.is_creating(batch_id)
        # an older header has neither planned nor changed, so it can't tell
        interrupted = not creating and "planned" in header and "changed" not in header
        return {
            **{k: header[k] for k in ("id", "user", "time", "run_id", "choice")},
            # an old header lacks the job, and changed is only there once creation ran to its end
            **{k: header[k] for k in ("job_id", "args", "planned", "changed") if k in header},
            "creating": creating,
            **({"interrupted": True} if interrupted else {}),
            "runs": runs,
            "counts": Counter(self.run_store.batch_states(batch_id)),
            "as_of": str(as_of),
        }

    def get_batches(self, before: str | None, limit: int, **filters: Any) -> dict:
        """Returns up to `limit` batches below `before` that match `filters`, and if more exist."""
        self.__check_batch_index()
        number = sys.maxsize
        if before is not None:
            match = BATCH_ID_REGEX.fullmatch(before)
            if match is None:
                raise ValueError(f"invalid before: {before}")
            number = int(match[1])
        # one extra to tell whether there are more
        starts = self.run_store.batch_start_summaries(number, limit + 1, **filters)
        batches = []
        for start in starts[:limit]:
            run = ujson.loads(start)["run_summary"]
            batch_id = run["rerun_batch"]["id"]
            try:
                self.__get_batch_header(batch_id)
            except RunError:
                # its first run can't be read
                continue
            # an old header lacks the job, which its first run has
            batch = {"job_id": run["job_id"], "args": run["args"]} | run["rerun_batch"]
            batches.append(
                batch
                | {
                    "creating": self.is_creating(batch_id),
                    "counts": Counter(self.run_store.batch_states(batch_id)),
                }
            )
        return {"batches": batches, "more": len(starts) > limit}

    async def cancel_batch(self, batch_id: str, *, user: str | None = None) -> list[str]:
        """Skips the scheduled and waiting runs of rerun batch `batch_id` and returns their IDs."""
        self.__check_batch_index()
        # an unknown batch raises here since the task group logs what a task raises
        self.__get_batch_header(batch_id)
        # creation would go on making runs that nothing skips
        if self.is_creating(batch_id):
            raise RunError(f"rerun batch {batch_id} is still being created")
        skips = self.__skip_batch_runs(batch_id, user)
        # a task of its own, which carries on if the caller is cancelled
        task = self.__tasks.add(f"cancel of rerun batch {batch_id} {id(skips)}", skips)
        return await asyncio.shield(task)

    async def __skip_batch_runs(self, batch_id: str, user: str | None) -> list[str]:
        """Skips the runs of batch `batch_id` and any that join it, and returns the skipped IDs."""
        skipped, seen = [], set()
        # read the runs again to include ones that joined while this yielded
        while new_ids := [i for i in self.run_store.batch_run_ids(batch_id) if i not in seen]:
            seen.update(new_ids)
            # where each run goes in the order, which for a retry is its original's place
            places = {}
            for run_id in new_ids:
                # don't stall the scheduler on a large batch
                await asyncio.sleep(0)
                try:
                    _, run = self.run_store.get(run_id)
                except (LookupError, SchemaError):
                    # the run is gone, like an archived one, or can't be read
                    continue
                places[run_id] = run_number(run.meta.get("retry", {}).get("original", run_id))
            # newest first, so a run is skipped before the runs it's pinned to
            for run_id in sorted(places, key=places.__getitem__, reverse=True):
                await asyncio.sleep(0)
                try:
                    # get it again since a scheduled run read earlier may have started
                    _, run = self.run_store.get(run_id)
                    await self.skip(run, user=user)
                except (LookupError, RunError):
                    # gone, or not scheduled or waiting
                    continue
                self.run_log.info(run, by_user(f"cancelled rerun batch {batch_id}", user))
                skipped.append(run_id)
        return skipped

    async def stop_run(self, run, *, user: str | None = None):
        """
        Transitions `run` to stopping, and requests its program to stop in a
        new task.

        The `run` must be either running, or else stopping in which case
        this is a no-op.

        Adds `{"stopping": True}` to the run's run state when it transitions to
        stopping.
        """
        if run.state == State.stopping:
            log.info(f"run already stopping: {run.run_id}")
            return

        if run.state != State.running:
            raise RuntimeError(f"can't stop run {run.run_id}: run is {run.state.name}")

        # Ask the run to stop. Guard against a DB row that says running but has no live program (e.g. a zombie left by
        # an old crash); match send_signal's behavior instead of silently getting stuck in stopping.
        running_program = self._running_programs.get(run.run_id)
        if running_program is None:
            raise RuntimeError(f"no running program for {run.run_id}")

        # Transition to stopping.
        self.run_log.record(run, by_user("stopping", user))
        self._transition(run, State.stopping, run_state=run.run_state | {"stopping": True})

        async def stop():
            try:
                await running_program.stop()
            except:
                log.info("program.stop() exception", exc_info=True)

        self.__stopping_tasks.add(run.run_id, stop())

    async def send_signal(self, run, signal, *, user: str | None = None):
        """
        :raise RuntimeError:
          `run` is not running.
        """
        signal = to_signal(signal)
        if run.state not in (State.running, State.stopping):
            raise RuntimeError(f"invalid run state for signal: {run.state.name}")
        running_program = self._running_programs.get(run.run_id)
        if running_program is None:
            raise RuntimeError("no running program to send signal to")

        self.run_log.info(run, by_user(f"sending {signal.name}", user))
        self._update_metadata(run, {"signals": run.meta.get("signals", []) + [signal.name]})
        try:
            await running_program.signal(signal)
        except Exception:
            self.run_log.exc(run, f"sending {signal.name} failed")
            raise RuntimeError(f"sending {signal.name} failed")

    async def shut_down(self):
        log.info("shutting down Apsis")
        gc.disable()
        # batches go first so they create no more runs
        await self.__batch_tasks.cancel_all()
        await self.__action_tasks.cancel_all()
        await self.__wait_tasks.cancel_all()
        await self.__run_tasks.cancel_all()
        await self.__stopping_tasks.cancel_all()
        await self.__tasks.cancel_all()
        log.info("Apsis shut down")

    async def __check_async(self):
        """
        Monitors the async event loop.
        Collects latency measurements.
        """
        while True:
            # Wake up on the next round 10 seconds.
            t = now()
            next_second = t.EPOCH + math.ceil((t - t.EPOCH + 0.01) / 10) * 10
            await asyncio.sleep(next_second - t)
            # See how late we are.
            latency = now() - next_second
            self._latency_values.append(latency)

    def get_stats(self):
        res = resource.getrusage(resource.RUSAGE_SELF)
        gc_stats = gc.get_stats()
        latency_values = self._latency_values.copy()
        self._latency_values.clear()
        stats = {
            "start_time": str(self.__start_time),
            "time": str(now()),
            "async": {
                "latency_count": len(latency_values) if latency_values else 0,
                "latency_min": min(latency_values) if latency_values else 0,
                "latency_max": max(latency_values) if latency_values else 0,
                "latency_avg": sum(latency_values) / len(latency_values) if latency_values else 0,
                "num_tasks": len(asyncio.all_tasks()),
            },
            "rusage_maxrss": res.ru_maxrss * 1024,
            "rusage_utime": res.ru_utime,
            "rusage_stime": res.ru_stime,
            "tasks": {
                "num_waiting": len(self.__wait_tasks),
                "num_running": len(self.__run_tasks),
                "num_stopping": len(self.__stopping_tasks),
                "num_action": len(self.__action_tasks),
            },
            "len_runlogdb_cache": len(self.__db.run_log_db._RunLogDB__cache),
            "scheduled": self.scheduled.get_stats(),
            "run_store": self.run_store.get_stats(),
            "outputs": self.outputs.get_stats(),
            "summary_publisher": self.summary_publisher.get_stats(),
            "gc": [s0 | s1 for s0, s1 in zip(gc_stats, more_gc_stats)],
        }

        try:
            with open("/proc/self/statm") as file:
                statm = list(map(int, next(file).strip().split()))
        except FileNotFoundError:
            pass
        else:
            stats.update(
                {
                    "statm_size": statm[0] * PAGESIZE,
                    "statm_resident": statm[1] * PAGESIZE,
                }
            )

        return stats


# -------------------------------------------------------------------------------


async def _wait_loop(apsis, run, timeout):
    """
    The wait loop for a single run.
    """
    conds = list(run.conds)
    # when the last pinned wait passed
    pinned_time = None

    def wait_with_timeout(cond_wait):
        """
        :param cond_wait:
          The cond's wait coro.
        """
        if timeout is None:
            waiting_timeout = None
        else:
            # Adjust timeout to be relative to the time the run started waiting,
            # or the time its last pinned wait passed.
            try:
                waiting_time = run.times["waiting"] if pinned_time is None else pinned_time
            except KeyError:
                log.error(f"no waiting time in run: {run}")
                waiting_timeout = timeout
            else:
                # Subtract time we have already waited from the timeout.
                waiting_timeout = timeout - (now() - waiting_time)
        return wait_for(cond_wait, waiting_timeout)

    if len(conds) > 0:
        apsis.run_log.record(run, f"waiting until: {conds[0]}")

    while len(conds) > 0:
        cond = conds[0]
        try:
            match cond:
                # a pinned wait has no time limit
                case PinnedDependency():
                    result = await wait_for(cond.wait(apsis.run_store), None)
                    pinned_time = now()

                case PolledCondition():
                    result = await wait_with_timeout(cond.wait())

                # Special handling for nonmonotonic conditions involving
                # other runs.  After async waiting the condition, check
                # one more time synchronously before continuing
                # (synchronously) to transition.
                case NonmonotonicRunStoreCondition():
                    while True:
                        result = await wait_with_timeout(cond.wait(apsis.run_store))
                        # Last check, synchronously.
                        result = cond.check(apsis.run_store)
                        if result is not False:
                            break

                case RunStoreCondition():
                    result = await wait_with_timeout(cond.wait(apsis.run_store))

                case _:
                    assert False, f"not implemented: {cond!r}"

        except asyncio.CancelledError:
            raise

        except asyncio.TimeoutError:
            msg = f"waiting for {cond}: timeout after {timeout} s"
            apsis.run_log.info(run, msg)
            apsis._transition(run, State.error, reason=msg)
            return

        except Exception:
            msg = f"waiting for {cond}: failed"
            log.error(msg, exc_info=True)
            apsis._run_exc(run, message=msg)
            return

        match result:
            case True:
                # The condition is satisfied.  Proceed to the next.
                conds.pop(0)
                if len(conds) > 0:
                    apsis.run_log.record(run, f"waiting until: {conds[0]}")

            case cond.Transition(state):
                # Force a transition.
                reason = result.reason or f"{state}: {cond}"
                apsis.run_log.info(run, reason)
                apsis._transition(run, state, reason=reason)
                # Don't wait for further conds.
                return

            case _:
                assert False, f"invalid condition wait result: {result!r}"

    else:
        # Start the run.
        apsis._start(run)


def get_lookback(cfg: dict) -> float | None:
    """
    Returns `runs.lookback` in seconds, or None for no lookback.

    :raise ValueError:
      The lookback isn't a positive duration.
    """
    lookback = nparse_duration(get_cfg(cfg, "runs.lookback", None))
    if lookback is not None and lookback <= 0:
        raise ValueError(f"runs.lookback must be positive: {lookback}")
    return lookback


def _unschedule_runs(apsis, job_id):
    """
    Deletes all scheduled expected runs of `job_id`.
    """
    _, runs = apsis.run_store.query(job_id=job_id, state=State.scheduled, limit_lookback=False)
    runs = [r for r in runs if r.expected]

    for run in runs:
        log.info(f"removing: {run.run_id}")
        apsis.scheduled.unschedule(run)
        apsis.run_store.remove(run.run_id)
        apsis.summary_publisher.publish(messages.make_run_delete(run))


async def reschedule_runs(apsis, job_id):
    """
    Reschedules runs of `job_id`.

    Unschedules and deletes existing scheduled runs.  Then rebuilds and
    reschedules runs according to the current job schedules.
    """
    scheduler = apsis.scheduler
    scheduled = apsis.scheduled

    # Get the time up to which scheduled runs were started.
    scheduled_time = scheduled.get_scheduled_time()
    # Get the time up to which jobs were scheduled.
    scheduler_time = scheduler.get_scheduler_time()

    # Unschedule all runs of this job.
    _unschedule_runs(apsis, job_id)

    # Restore scheduled runs, by rebuilding them between the scheduled time
    # and the scheduler time.
    job = apsis.jobs.get_job(job_id)
    schedule = list(get_insts_to_schedule(job, scheduled_time, scheduler_time))
    for time, stop_time, inst in schedule:
        await apsis.schedule(time, inst, expected=True, stop_time=stop_time)


async def _refresh_runs(apsis: Apsis, job_ids: frozenset[str]) -> None:
    """
    Refreshes waiting and scheduled runs of `job_ids` that weren't rebuilt from
    their schedules.
    """
    run_ids = [
        r.run_id
        for r in itertools.chain(apsis.run_store.get_active_runs(), apsis.scheduled.get_runs())
        if r.inst.job_id in job_ids and not r.expected
    ]
    for run_id in run_ids:
        # get the run again
        _, run = apsis.run_store.get(run_id)
        if run.state in {State.scheduled, State.waiting}:
            try:
                await apsis.refresh(run)
            except RunError as exc:
                apsis.run_log.info(run, str(exc))


async def reload_jobs(apsis, *, dry_run=False, user: str | None = None):
    """
    :param dry_run:
      If true, determine changes but don't apply them.
    :param user:
      If not none, user who requested the reload, included in the log.
    :return:
      Job IDs that have been removed, job IDs that have been added, and job IDs
      that have changed.
    """
    # FIXME: Refactor to avoid using private attributes and methods.
    jobs0 = apsis.jobs._Jobs__jobs_dir
    job_db = apsis.jobs._Jobs__job_db

    # Reload the contents of the jobs dir.
    log.info(by_user(f"reloading jobs from {jobs0.path}", user))
    jobs1 = await load_jobs_dir(jobs0.path)

    # Diff them.
    rem_ids, add_ids, chg_ids = diff_jobs_dirs(jobs0, jobs1)

    if not dry_run:
        for job_id in rem_ids:
            log.info(f"unscheduling removed job: {job_id}")
            _unschedule_runs(apsis, job_id)
        for job_id in chg_ids:
            log.info(f"unscheduling changed job: {job_id}")
            _unschedule_runs(apsis, job_id)

        # Use the new jobs, including for scheduling.
        apsis.jobs = Jobs(jobs1, job_db)
        apsis.scheduler.set_jobs(apsis.jobs)

        # Reschedule runs.
        for job_id in add_ids:
            log.info(f"scheduling added job: {job_id}")
            await reschedule_runs(apsis, job_id)
        for job_id in sorted(chg_ids):
            log.info(f"scheduling changed: {job_id}")
            await reschedule_runs(apsis, job_id)

        # refresh runs only after every changed job is rescheduled
        await _refresh_runs(apsis, chg_ids)

        # Publish job changes.
        publish = apsis.summary_publisher.publish
        for job_id in rem_ids:
            publish(messages.make_job_delete(job_id))
        for job_id in add_ids:
            publish(
                messages.make_job_add(apsis.jobs.get_job(job_id), jobs=apsis.jobs, cfg=apsis.cfg)
            )
        for job_id in chg_ids:
            publish(messages.make_job(apsis.jobs.get_job(job_id), jobs=apsis.jobs, cfg=apsis.cfg))

    return rem_ids, add_ids, chg_ids
