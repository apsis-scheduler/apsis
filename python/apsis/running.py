"""
Managing runs in the _running_ state.
"""

import asyncio
import logging
from ora import Time, now
import traceback
from typing import TYPE_CHECKING

from apsis.cond.dependency import get_pins
from apsis.lib.cmpr import compress_async
from apsis.program.base import (
    Output,
    OutputMetadata,
    ProgramRunning,
    ProgramError,
    ProgramFailure,
    ProgramSuccess,
    ProgramUpdate,
)
from apsis.rerun_changes import META_KEY
from apsis.runs import Run
from apsis.states import State

if TYPE_CHECKING:
    from apsis.apsis import Apsis

log = logging.getLogger(__name__)

# -------------------------------------------------------------------------------


async def _maybe_compress(outputs, *, compression="br", min_size=16384):
    """
    Compresses final outputs, if needed.
    """

    async def _cmpr(output):
        if output.compression is None and output.metadata.length >= min_size:
            # Compress the output.
            try:
                compressed = await compress_async(output.data, compression)
            except RuntimeError as exc:
                log.error(f"{exc}; not compressing")
                return output
            else:
                return Output(output.metadata, compressed, compression)
        else:
            return output

    o = await asyncio.gather(*(_cmpr(o) for o in outputs.values()))
    return dict(zip(outputs.keys(), o))


def _program_meta(meta: dict | None) -> dict:
    """
    Returns a run metadata update for program metadata `meta`.

    A run's program metadata is replaced by, rather than merged with, the
    metadata of each program update, so a program that reports no metadata must
    produce no update at all.  Otherwise it would erase what is already known
    about the program, such as the host and pid of a process that Apsis has
    lost track of.
    """
    return {"program": meta} if meta else {}


async def _retry(apsis: "Apsis", run: Run) -> dict:
    """Schedules the retry of `run` finishing now, if it gets one, and returns retry metadata updates."""
    try:
        retry = apsis.jobs.get_job(run.inst.job_id).retry
    except LookupError:
        retry = None
    meta = run.meta.get("retry")
    if meta is None and retry is None:
        return {}
    meta = meta or {"attempt": 0}
    if retry is None:
        return {"retry": meta | {"pending": False}}
    meta = meta | {"count": retry.count}
    time = now() + retry.delay
    stop = run.times.get("stop")
    next_id = None
    if (
        meta["attempt"] < retry.count
        and run.state != State.stopping
        and not run.meta.get("signals")
        and (stop is None or time <= stop)
    ):
        next_id = await _schedule_retry(apsis, run, meta, time)
    if next_id is None:
        return {"retry": meta | {"pending": False}}
    return {"retry": meta | {"pending": True, "next": next_id}}


async def _schedule_retry(apsis: "Apsis", run: Run, retry: dict, time: Time) -> str | None:
    """Schedules the next attempt of `run` at `time` and returns its run ID, or none if it can't."""
    meta = {
        "retry": {
            "attempt": retry["attempt"] + 1,
            "count": retry["count"],
            "original": retry.get("original", run.run_id),
        }
    }
    batch = run.meta.get("rerun_batch")
    if batch is not None:
        # a retry stays in the batch, without the header the first run has
        meta["rerun_batch"] = {"id": batch["id"]}
    if META_KEY in run.meta:
        meta[META_KEY] = run.meta[META_KEY]
    try:
        new_run = await apsis.rerun(run, time=time, meta=meta, pins=get_pins(run.conds))
    except Exception:
        apsis.run_log.exc(run, "scheduling retry failed")
        return None
    if batch is not None:
        try:
            pinned = list(get_pins(new_run.conds).values())
            apsis.add_to_batch(batch["id"], new_run.run_id, pinned=pinned)
        except Exception:
            apsis.run_log.exc(run, "adding retry to rerun batch failed")
    if new_run.state == State.error:
        apsis.run_log.info(run, f"retry {new_run.run_id} could not be scheduled")
        return None
    apsis.run_log.info(run, f"retry scheduled as {new_run.run_id}")
    return new_run.run_id


async def _process_updates(apsis, run):
    """
    Processes program `updates` for `run` until the program is finished.
    """
    running_program = apsis._running_programs.get(run.run_id)
    assert running_program is not None

    run_id = run.run_id
    updates = aiter(running_program.updates)

    try:
        # Handle startup phase - loop until we get ProgramRunning or an error
        while run.state == State.starting:
            update = await anext(updates)
            match update:
                case ProgramUpdate() as update:
                    # Handle intermediate updates during startup
                    if update.outputs is not None:
                        apsis._update_output_data(run, update.outputs, False)
                    apsis._update_metadata(run, _program_meta(update.meta))

                case ProgramRunning() as running:
                    apsis.run_log.record(run, "running")
                    apsis._transition(
                        run,
                        State.running,
                        run_state=running.run_state,
                        meta=_program_meta(running.meta),
                        times=running.times,
                    )
                    break

                case ProgramError() as error:
                    apsis.run_log.info(run, f"error: {error.message}")
                    apsis._update_output_data(run, error.outputs, persist=True)
                    apsis._transition(
                        run,
                        State.error,
                        reason=error.message,
                        meta=_program_meta(error.meta),
                        times=error.times,
                    )
                    return

                case _ as update:
                    assert False, f"unexpected update: {update}"

        assert run.state == State.running

        # Does this run have a scheduled stop time?
        try:
            stop_time = run.times["stop"]
        except KeyError:
            stop_task = None
        else:
            # Start a task to stop the run at the scheduled time.
            async def stop():
                # Wait until the stop time.
                duration = stop_time - now()
                log.debug(f"{run_id}: running for {duration:.3f} s until stop")
                await asyncio.sleep(duration)
                await apsis.stop_run(run)
                # The main update loop handles updates in response.

            stop_task = asyncio.create_task(stop())

        while run.state in (State.running, State.stopping):
            update = await anext(updates)
            match update:
                case ProgramUpdate() as update:
                    if update.outputs is not None:
                        apsis._update_output_data(run, update.outputs, False)
                    apsis._update_metadata(run, _program_meta(update.meta))

                case ProgramSuccess() as success:
                    apsis.run_log.record(run, "success")
                    apsis._update_output_data(run, await _maybe_compress(success.outputs), True)
                    apsis._transition(
                        run,
                        State.success,
                        meta=_program_meta(success.meta),
                        times=success.times,
                    )

                case ProgramFailure() as failure:
                    # Program ran and failed.
                    apsis.run_log.record(run, f"failure: {failure.message}")
                    apsis._update_output_data(run, await _maybe_compress(failure.outputs), True)
                    retry_meta = await _retry(apsis, run)
                    apsis._transition(
                        run,
                        State.failure,
                        reason=failure.message,
                        meta=_program_meta(failure.meta) | retry_meta,
                        times=failure.times,
                    )

                case ProgramError() as error:
                    apsis.run_log.info(run, f"error: {error.message}")
                    apsis._update_output_data(run, await _maybe_compress(error.outputs), True)
                    retry_meta = await _retry(apsis, run)
                    apsis._transition(
                        run,
                        State.error,
                        reason=error.message,
                        meta=_program_meta(error.meta) | retry_meta,
                        times=error.times,
                    )

                case _ as update:
                    assert False, f"unexpected update: {update}"

        else:
            # Cancel the stop task.
            if stop_task is not None:
                stop_task.cancel()
                await stop_task

            # Exhaust the async iterator, so that cleanup can run.
            try:
                update = await anext(updates)
            except StopAsyncIteration:
                # Expected.
                pass
            else:
                assert False, f"unexpected update: {update}"

    except (asyncio.CancelledError, StopAsyncIteration):
        # We do not transition the run here.  The run can survive an Apsis
        # restart and we can connect to it later.
        pass

    except Exception as exc:
        # Program raised some other exception.
        apsis.run_log.exc(run, "error: internal")
        tb = traceback.format_exc().encode()
        output = Output(OutputMetadata("traceback", length=len(tb)), tb)
        apsis._update_output_data(run, {"outputs": output}, True)
        apsis._transition(run, State.error, reason=f"internal error: {exc}", force=True)

    finally:
        apsis._running_programs.pop(run.run_id, None)
