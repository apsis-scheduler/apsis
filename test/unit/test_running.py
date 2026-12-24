"""
Tests processing of program updates for a run, in `apsis.running`.
"""

import ora
import pytest

from apsis.apsis import Apsis
from apsis.jobs import InMemoryJobs, Job, Retry
from apsis.lib import memo
from apsis.program.base import (
    ProgramError,
    ProgramFailure,
    ProgramRunning,
    ProgramSuccess,
    ProgramUpdate,
    RunningProgram,
)
from apsis.running import _process_updates
from apsis.runs import Instance, Run
from apsis.states import State

# -------------------------------------------------------------------------------

RUN_STATE = {"conn_id": "conn0", "proc_id": "proc0"}

# Metadata a Procstar program reports once the process is running.
PROGRAM_META = {
    "procstar_proc_id": "proc0",
    "procstar_conn": {"conn_id": "conn0"},
    "procstar_agent": {"hostname": "host0"},
    "proc_stat": {"pid": 12345},
}


class _FixedRunningProgram(RunningProgram):
    """
    Running program that yields a fixed sequence of updates.
    """

    def __init__(self, run_id, updates):
        super().__init__(run_id)
        self.__updates = updates

    @memo.property
    async def updates(self):
        for update in self.__updates:
            yield update


class _RunLog:
    def __init__(self):
        self.messages = []

    def record(self, run, message, **kw_args):
        self.messages.append(str(message))

    info = record
    error = record

    def exc(self, run, message=None, **kw_args):
        self.messages.append(str(message))


class _Publisher:
    def __contains__(self, run_id):
        return False

    def publish(self, *args, **kw_args):
        pass

    def close(self, run_id):
        pass


class _RunStore:
    def update(self, run, time):
        pass


class _FakeApsis:
    """
    Minimal stand-in for `Apsis`, wired to the real transition and metadata
    logic, so that metadata semantics are tested for real.
    """

    _transition = Apsis._transition
    _update_metadata = Apsis._update_metadata

    # `Apsis._transition` uses these two private attributes; Python mangles
    # their names with the class that defines the method, so provide them under
    # the mangled names.  The db is used only for expected runs, which these
    # tests don't create.
    _Apsis__db = None
    _Apsis__start_actions = staticmethod(lambda run: None)

    def __init__(self, run, updates):
        self.jobs = InMemoryJobs([])
        self.run_log = _RunLog()
        self.run_store = _RunStore()
        self.run_update_publisher = _Publisher()
        self.summary_publisher = _Publisher()
        self.output_update_publisher = _Publisher()
        self.outputs = {}
        self._running_programs = {run.run_id: _FixedRunningProgram(run.run_id, updates)}

    def _update_output_data(self, run, outputs, persist):
        self.outputs.update(outputs)


def _make_run(updates):
    """
    Returns a run in the starting state, and a `_FakeApsis` to drive it.

    :param updates:
      The sequence of program updates to feed to the run.
    """
    run = Run(Instance("job", {}))
    run.run_id = "r0"
    apsis = _FakeApsis(run, updates)
    apsis._transition(run, State.scheduled, times={"schedule": ora.now()})
    apsis._transition(run, State.starting)
    return apsis, run


# -------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("result", "state"),
    (
        (ProgramSuccess(), State.success),
        (ProgramFailure("exit code 1"), State.failure),
        (ProgramError("reconnect failed: proc0: unknown connection: conn0"), State.error),
    ),
    ids=("success", "failure", "error"),
)
@pytest.mark.asyncio
async def test_result_without_metadata_keeps_program_metadata(result, state):
    """
    A program result with no metadata of its own doesn't erase program metadata.

    The error case is the reconnect failure: the run was running, so its
    metadata records the host and pid of the process, then Apsis fails to
    reconnect to the process and errors the run.  The metadata is exactly
    what's needed to go find the abandoned process, so it must survive.
    """
    apsis, run = _make_run(
        [
            ProgramRunning(RUN_STATE, meta=PROGRAM_META),
            result,
        ]
    )

    await _process_updates(apsis, run)

    assert run.state == state
    assert run.meta["program"] == PROGRAM_META


@pytest.mark.asyncio
async def test_error_keeps_startup_metadata():
    """
    An error while starting doesn't erase metadata reported during startup.

    A program may report metadata about resources it acquired before the
    process is running, e.g. an AWS ECS task; erasing it leaks the resource.
    """
    error = ProgramError("start failed: proc0: no open connection in group")
    STARTUP_META = {"aws_ecs": {"task_id": "task0", "cluster_name": "cluster0"}}
    apsis, run = _make_run(
        [
            ProgramUpdate(meta=STARTUP_META),
            error,
        ]
    )

    await _process_updates(apsis, run)

    assert run.state == State.error
    assert run.meta["program"] == STARTUP_META
    assert run.meta["state_reason"] == error.message


@pytest.mark.asyncio
async def test_update_without_metadata_keeps_program_metadata():
    """
    A program update with no metadata doesn't erase program metadata.
    """
    apsis, run = _make_run(
        [
            ProgramRunning(RUN_STATE, meta=PROGRAM_META),
            ProgramUpdate(outputs={}),
            ProgramSuccess(meta=PROGRAM_META),
        ]
    )

    await _process_updates(apsis, run)

    assert run.state == State.success
    assert run.meta["program"] == PROGRAM_META


@pytest.mark.asyncio
async def test_result_metadata_replaces_program_metadata():
    """
    A program result with metadata of its own replaces the program metadata.
    """
    ERROR_META = {**PROGRAM_META, "status": {"exit_code": None, "signal": "SIGKILL"}}
    apsis, run = _make_run(
        [
            ProgramRunning(RUN_STATE, meta=PROGRAM_META),
            ProgramError("procstar: oh no", meta=ERROR_META),
        ]
    )

    await _process_updates(apsis, run)

    assert run.state == State.error
    assert run.meta["program"] == ERROR_META
    assert run.meta["state_reason"] == "procstar: oh no"


@pytest.mark.asyncio
async def test_failure_sets_state_reason():
    """
    A program failure records its message as the reason.
    """
    apsis, run = _make_run(
        [
            ProgramRunning(RUN_STATE, meta=PROGRAM_META),
            ProgramFailure("exit code 1"),
        ]
    )

    await _process_updates(apsis, run)

    assert run.state == State.failure
    assert run.meta["state_reason"] == "exit code 1"


@pytest.mark.asyncio
async def test_internal_error_sets_state_reason():
    """
    An unexpected exception while processing updates records a reason.
    """
    # bogus update hits the generic exception branch
    apsis, run = _make_run([object()])

    await _process_updates(apsis, run)

    assert run.state == State.error
    assert run.meta["state_reason"].startswith("internal error:")


@pytest.mark.asyncio
async def test_retry_schedule_exception_keeps_failure():
    """
    An exception while scheduling a retry leaves the run as failure.
    """
    apsis, run = _make_run([ProgramRunning(RUN_STATE), ProgramFailure("exit code 1")])
    apsis.jobs = InMemoryJobs([Job("job", retry=Retry(1, 0))])

    async def rerun(run, **kw_args):
        raise RuntimeError("database is locked")

    apsis.rerun = rerun

    await _process_updates(apsis, run)

    assert run.state == State.failure
    assert run.meta["state_reason"] == "exit code 1"
    assert run.meta["retry"] == {"attempt": 0, "count": 1, "pending": False}
    assert "scheduling retry failed" in apsis.run_log.messages


@pytest.mark.asyncio
async def test_retry_batch_list_exception_keeps_retry():
    """
    An exception while listing a retry in its rerun batch doesn't lose the retry.
    """
    apsis, run = _make_run([ProgramRunning(RUN_STATE), ProgramFailure("exit code 1")])
    run.meta["rerun_batch"] = {"id": "b0"}
    apsis.jobs = InMemoryJobs([Job("job", retry=Retry(1, 0))])

    async def rerun(run, **kw_args):
        new_run = Run(run.inst)
        new_run.run_id = "r1"
        return new_run

    def add_to_batch(batch_id, run_id, **kw_args):
        raise RuntimeError("database is locked")

    apsis.rerun = rerun
    apsis.add_to_batch = add_to_batch

    await _process_updates(apsis, run)

    assert run.state == State.failure
    assert run.meta["retry"] == {"attempt": 0, "count": 1, "pending": True, "next": "r1"}
    assert "adding retry to rerun batch failed" in apsis.run_log.messages


@pytest.mark.asyncio
async def test_retry_error_after_start():
    """
    A run that errors after its program started is retried.
    """
    apsis, run = _make_run([ProgramRunning(RUN_STATE), ProgramError("reconnect failed")])
    apsis.jobs = InMemoryJobs([Job("job", retry=Retry(1, 0))])
    metas = []

    async def rerun(run, *, time, meta, pins):
        metas.append(meta)
        new_run = Run(run.inst)
        new_run.run_id = "r1"
        return new_run

    apsis.rerun = rerun

    await _process_updates(apsis, run)

    assert run.state == State.error
    assert run.meta["retry"] == {"attempt": 0, "count": 1, "pending": True, "next": "r1"}
    assert metas == [{"retry": {"attempt": 1, "count": 1, "original": "r0"}}]


@pytest.mark.parametrize(
    "result",
    (ProgramFailure("exit code 1"), ProgramError("reconnect failed")),
    ids=("failure", "error"),
)
@pytest.mark.asyncio
async def test_retry_next_in_finishing_transition(result):
    """
    The finishing transition's metadata, which actions see, has the retry's run ID.
    """
    apsis, run = _make_run([ProgramRunning(RUN_STATE), result])
    apsis.jobs = InMemoryJobs([Job("job", retry=Retry(1, 0))])
    retries = []
    apsis._Apsis__start_actions = lambda run: retries.append(run.meta.get("retry"))

    async def rerun(run, **kw_args):
        new_run = Run(run.inst)
        new_run.run_id = "r1"
        return new_run

    apsis.rerun = rerun

    await _process_updates(apsis, run)

    assert retries[-1] == {"attempt": 0, "count": 1, "pending": True, "next": "r1"}


def test_transition_state_reason_set_and_cleared():
    """
    `_transition` records the reason, and a later transition clears it.
    """
    run = Run(Instance("job", {}))
    run.run_id = "r0"
    apsis = _FakeApsis(run, [])
    apsis._transition(run, State.scheduled, times={"schedule": ora.now()})
    apsis._transition(run, State.starting)

    apsis._transition(run, State.error, reason="dependency timed out", force=True)
    assert run.meta["state_reason"] == "dependency timed out"

    # later transition with no reason clears it
    apsis._transition(run, State.success, force=True)
    assert run.meta["state_reason"] is None
