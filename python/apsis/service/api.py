import asyncio
from collections.abc import Iterable
import itertools
import logging
import ora
import re
import sanic
from sanic.exceptions import InvalidUsage
import time
import ujson
from urllib.parse import unquote, parse_qs
import websockets

from . import messages
from .summary import (
    _parse_arg,
    make_summary_predicate,
    parse_summary_scope,
    send_scoped_init,
    send_window_init,
)
from apsis import procstar
from apsis.lib import asyn
from apsis.lib.api import (
    response_json,
    error,
    time_to_jso,
    to_bool,
    encode_response,
    runs_to_jso,
    run_to_summary_jso,
    job_to_jso,
    output_metadata_to_jso,
    run_log_to_jso,
    output_to_http_message,
)
import apsis.lib.itr
from apsis.lib.timing import Timer
from apsis.lib.json import check_schema
from apsis.lib.parse import parse_duration
from apsis.lib.sys import to_signal
from apsis.states import to_state
from ..downstream import CHOICES
from ..exc import SchemaError
from ..jobs import JOB_RUNS_SUFFIX, jso_to_job
from ..rerun_changes import check_changes, get_changeable
from ..run_window import WindowUnavailable
from ..runs import Instance, RunError, run_number

log = logging.getLogger(__name__)

# Time to wait for new items to arrive when bundling a websocket message.
WS_DRAIN_TIME = 0.5
# Max number of items to send in one websocket message.
WS_CHUNK = 4096
# Send bigger chunks when the json is pre-serialized
WS_RAW_CHUNK = 2**16

# runs per page, fixed so one decode on the loop stays small
PAGE_SIZE = 200

# largest cursor sqlite can bind as a signed 64 bit int
MAX_CURSOR = 2**63 - 1

# rerun batches per page, if not asked for and at most
BATCH_PAGE_SIZE = 50
MAX_BATCH_PAGE_SIZE = 200


def _pop_arg(args, name: str) -> str | None:
    """
    Pops query param `name` from `args`, allowing at most one value.

    :return:
      The single value, or None if absent.
    :raise ValueError:
      `name` was given more than once.
    """
    values = args.pop(name, None)
    if values is None:
        return None
    if len(values) != 1:
        raise ValueError(f"{name} may be given at most once")
    return values[0]


def _parse_cursor(args) -> str | None:
    """
    Pops and validates the `cursor` query param from `args`.

    :return:
      A validated run_id, or None.
    :raise ValueError:
      `cursor` is malformed, too large, or repeated.  The caller should return
      a 400.
    """
    cursor = _pop_arg(args, "cursor")
    if cursor is not None:
        # cursor must be rN and fit a signed 64 bit sqlite integer, raises on bad
        if run_number(cursor) > MAX_CURSOR:
            raise ValueError(f"cursor too large: {cursor}")
    return cursor


def _parse_schedule_span_args(args) -> tuple[ora.Time | None, ora.Time | None]:
    """Parse and consume the optional schedule bounds.

    :param args: Mutable query parameters with a list of values per name.
    :return: Start and end times, with None for omitted bounds.
    :raise ValueError: Bounds are invalid, repeated, or not in increasing order.
    """
    bounds = []
    for name in ("schedule_since", "schedule_until"):
        value = _pop_arg(args, name)
        try:
            bounds.append(None if value is None else ora.Time(value))
        except (ValueError, OverflowError):
            raise ValueError(f"invalid {name}: {value}")

    since, until = bounds
    if since is not None and until is not None and since >= until:
        raise ValueError("schedule_since must be before schedule_until")
    return since, until


# -------------------------------------------------------------------------------


def parse_query(query):
    parts = parse_qs(query, keep_blank_values=True)
    return {n: v[0] for n, v in parts.items()}


API = sanic.Blueprint("v1")


@API.exception(RunError)
def no_such_process_error(request, exception):
    return error(exception, status=400)


@API.route("/alive")
async def live(request):
    return response_json({})


@API.route("/running")
async def running(request):
    # Block until running.
    apsis = request.app.apsis
    await apsis.running_flag.wait()
    return response_json({})


@API.route("/stats")
async def stats(request):
    stats = request.app.apsis.get_stats()
    return response_json(stats)


@API.route("/whoami")
async def whoami(request: sanic.Request) -> sanic.HTTPResponse:
    return response_json({"user": request.ctx.user})


# -------------------------------------------------------------------------------
# Jobs


class JobLookupError(LookupError):
    pass


@API.exception(JobLookupError)
def job_lookup_error(request, exception):
    return error(exception, status=400)


class AmbiguousJobError(ValueError):
    pass


@API.exception(AmbiguousJobError)
def ambiguous_job_error(request, exception):
    return error(exception, status=400)


def match(choices, target):
    """
    Matches `target` to one of `choices`.

    Splits the target and each choice into words.  Selects a choice such that
    each word in the target appears as a word in the choice, at least as a
    prefix.

    :return:
      The matching choice.
    """
    REGEX = re.compile(r"[^A-Za-z0-9]")

    def words(target):
        return set(REGEX.split(target))

    target_words = words(target)

    def match(choice):
        choice_words = words(choice)
        return all(any(cw.startswith(sw) for cw in choice_words) for sw in target_words)

    choices = {c for c in choices if match(c)}

    if len(choices) == 0:
        raise JobLookupError("no job id match: " + target)
    elif len(choices) == 1:
        return next(iter(choices))
    else:
        if len(choices) > 8:
            choices = ", ".join(list(choices)[:8]) + " …"
        else:
            choices = ", ".join(choices)
        raise AmbiguousJobError("ambiguous job id: " + choices)


def match_job_id(jobs, job_id):
    """
    Matches `job_id` as an exact or fuzzy match.
    """
    # Try for an exact match first.
    try:
        jobs.get_job(job_id)
    except LookupError:
        pass
    else:
        return job_id

    # FIXME: Cache job ids (or word split job ids) to make this efficient.
    job_ids = [j.job_id for j in jobs.get_jobs(ad_hoc=False)]
    return match(job_ids, job_id)


@API.route("/jobs/<job_id:path>")
async def job(request, job_id):
    # A separate /jobs/<job_id:path>/runs route overlaps this path route.
    # Sanic 21.6 registers blueprint routes from a set in arbitrary order.
    # Dispatch explicitly so handler selection is independent of that order.
    # Check the raw suffix before unquoting: /jobs/X%2Fruns fetches the job
    # X/runs, while /jobs/X%2Fruns/runs fetches that job's runs.  Keep automatic
    # route unquoting disabled so these requests remain distinguishable.
    if job_id.endswith(JOB_RUNS_SUFFIX):
        return await job_runs(request, job_id[: -len(JOB_RUNS_SUFFIX)])

    jobs = request.app.apsis.jobs
    try:
        job_id = match_job_id(jobs, unquote(job_id))
    except LookupError:
        return error(f"no job_id {job_id}", status=404)
    job = jobs.get_job(job_id)
    return response_json(job_to_jso(job, jobs=jobs, cfg=request.app.apsis.cfg))


async def job_runs(request, job_id):
    """
    Serves `GET /jobs/<job_id>/runs`; dispatched from `job()`, not routed.

    One page plus a paging.next cursor, same shape as GET /runs.  Only
    `cursor` is read, other query params are ignored.
    """
    apsis = request.app.apsis
    try:
        cursor = _parse_cursor(request.args)
    except ValueError as exc:
        return error(str(exc), 400)
    job_id = match_job_id(apsis.jobs, unquote(job_id))
    when = ora.now()
    runs, next_cursor = apsis.run_store.query_page(job_id=job_id, cursor=cursor, limit=PAGE_SIZE)
    result = runs_to_jso(request.app, when, runs)
    result["paging"] = {"next": next_cursor}
    return response_json(result)


@API.route("/jobs")
async def jobs(request):
    """
    Returns (non ad-hoc) jobs.
    """
    args = request.args
    try:
        (label,) = args["label"]
    except KeyError:
        label = None

    all_jobs = request.app.apsis.jobs
    jso = [
        job_to_jso(j, jobs=all_jobs, cfg=request.app.apsis.cfg)
        for j in all_jobs.get_jobs(ad_hoc=False)
        if label is None or label in j.meta.get("labels")
    ]
    return response_json(jso)


# -------------------------------------------------------------------------------
# Runs


@API.route("/runs/<run_id>", methods={"GET"})
async def run(request, run_id):
    try:
        when, run = request.app.apsis.run_store.get(run_id)
    except LookupError:
        return error(f"unknown run {run_id}", 404)

    jso = runs_to_jso(request.app, when, [run])
    return response_json(jso)


@API.route("/runs/<run_id>/log", methods={"GET"})
async def run_log(request, run_id):
    try:
        run_log = request.app.apsis.get_run_log(run_id)
    except LookupError:
        return error(f"unknown run {run_id}", 404)

    return response_json(
        {
            "run_log": [
                {
                    "run_id": r["run_id"],
                    "timestamp": time_to_jso(r["timestamp"]),
                    "message": r["message"],
                }
                for r in sorted(run_log, key=lambda r: r["timestamp"])
            ]
        }
    )


@API.websocket("/runs/<run_id>/updates")
async def websocket_run_updates(request, ws, run_id):
    # request.query_args doesn't work correctly for ws endpoints?
    init = "init" in request.query_string.split("&")

    # Make sure the run exists.
    try:
        _ = request.app.apsis.run_store.get(run_id)
    except LookupError:
        await ws.close()
        return

    apsis = request.app.apsis
    with apsis.run_update_publisher.subscription(run_id) as subscription:
        if init:
            # Initialize run metadata.
            try:
                _, run = apsis.run_store.get(run_id)
            except LookupError:
                return error(f"unknown run {run_id}", 404)

            # Initialize run log.
            try:
                run_log = apsis.get_run_log(run_id)
            except KeyError:
                run_log = []

            # Initialize output metadata.
            try:
                outputs = apsis.outputs.get_metadata(run_id)
            except KeyError:
                outputs = {}
            await ws.send(
                ujson.dumps(
                    {
                        "run": run_to_summary_jso(run),
                        "meta": run.meta,
                        "run_log": run_log_to_jso(run_log),
                        "outputs": {n: o.to_jso() for n, o in outputs.items()},
                    }
                )
            )

        async for msg in subscription:
            await ws.send(ujson.dumps(msg))


@API.route("/runs/<run_id>/outputs", methods={"GET"})
async def run_output_meta(request, run_id):
    try:
        outputs = request.app.apsis.outputs.get_metadata(run_id)
    except KeyError:
        log.error(f"unknown run {run_id}", exc_info=True)
        return error(f"unknown run {run_id}", 404)

    jso = output_metadata_to_jso(request.app, run_id, outputs)
    return response_json(jso)


@API.route("/runs/<run_id>/output/<output_id>", methods={"GET"})
async def run_output(request, run_id, output_id):
    try:
        output = request.app.apsis.outputs.get_output(run_id, output_id)
    except LookupError as exc:
        return error(exc, 404)
    else:
        headers, data = encode_response(request.headers, output.data, output.compression)
        headers["Content-Type"] = output.metadata.content_type
        return sanic.response.raw(data, headers=headers)


@API.websocket("/runs/<run_id>/output/<output_id>/updates")
async def websocket_output_updates(request, ws, run_id, output_id):
    query = parse_query(request.query_string)
    try:
        start = int(query["start"])
    except (KeyError, ValueError):
        start = None

    apsis = request.app.apsis
    # Make sure the run exists.
    try:
        _, run = request.app.apsis.run_store.get(run_id)
    except LookupError:
        await ws.close()
        return

    if run.state.finished:
        # The run is finished; there won't be any future output.
        if start is not None:
            # Send existing outputs.
            try:
                output = apsis.outputs.get_output(run_id, output_id)
            except LookupError:
                log.warning(f"no output: {run_id} {output_id}")
            else:
                msg = output_to_http_message(output, interval=(start, None))
                await ws.send(msg)

    else:
        # The run is not finished, so subscribe for live updates.
        with apsis.output_update_publisher.subscription(run_id) as sub:
            try:
                output = apsis.outputs.get_output(run_id, output_id)
                if start is not None and output.compression is None:
                    # Send the output data up to now.
                    msg = output_to_http_message(output, interval=(start, None))
                    await ws.send(msg)
                cur = output.metadata.length
            except LookupError:
                # No output yet.
                cur = 0

            async for output in sub:
                if output.compression is not None:
                    # Compressed output means the run is finished.
                    break

                msg = output_to_http_message(output, interval=(cur, None))
                await ws.send(msg)
                cur = output.metadata.length

    await ws.close()


@API.route("/runs/<run_id>/state", methods={"GET"})
async def run_state_get(request, run_id):
    try:
        _, run = request.app.apsis.run_store.get(run_id)
    except LookupError:
        return error(f"unknown run {run_id}", 404)
    return response_json({"state": run.state})


@API.route("/runs/<run_id>/skip", methods={"POST"})
async def run_skip(request, run_id):
    state = request.app.apsis
    try:
        _, run = state.run_store.get(run_id)
    except LookupError:
        return error(f"unknown run {run_id}", 404)
    await state.skip(run, user=request.ctx.user)
    return response_json({})


@API.route("/runs/<run_id>/start", methods={"POST"})
async def run_start(request, run_id):
    state = request.app.apsis
    try:
        _, run = state.run_store.get(run_id)
    except LookupError:
        return error(f"unknown run {run_id}", 404)
    await state.start(run, user=request.ctx.user)
    return response_json({})


def _parse_rerun_batch(body: dict) -> tuple[str, set[Instance] | None, bool]:
    """Returns the choice, included instances, and whether to rerun the run of a batch request."""
    with check_schema(body) as pop:
        choice = pop("downstream")
        include = pop("include", default=None)
        rerun_root = pop("rerun_root", default=True)
        if choice not in CHOICES:
            raise ValueError(f"unknown downstream choice: {choice}")
        if not isinstance(rerun_root, bool):
            raise ValueError("rerun_root must be a boolean")
        # a null include is rejected rather than rerunning everything
        if "include" in body:
            if not (
                isinstance(include, list)
                and all(
                    isinstance(i, dict)
                    and i.keys() == {"job_id", "args"}
                    and isinstance(i["job_id"], str)
                    and isinstance(i["args"], dict)
                    for i in include
                )
            ):
                raise ValueError("include must be a list of objects with job_id and args")
            include = {Instance(i["job_id"], i["args"]) for i in include}
        return choice, include, rerun_root


@API.route("/runs/<run_id>/rerun", methods={"POST"})
async def run_rerun(request, run_id):
    state = request.app.apsis
    try:
        _, run = state.run_store.get(run_id)
    except LookupError:
        return error(f"unknown run {run_id}", 404)

    try:
        body = request.json if request.body else {}
    except InvalidUsage:
        body = None
    if not isinstance(body, dict):
        return error("request body must be a JSON object", 400)
    user, changes, batch = request.ctx.user, None, None
    try:
        if "changes" in body:
            changes = check_changes(
                state.cfg, run, body.pop("changes"), user, state.get_job_program
            )
            # the changes only go to the run itself
            if body.get("rerun_root", True) is not True:
                raise SchemaError("can't rerun with changes unless rerun_root is true")
            if "downstream" not in body and (extra := body.keys() - {"rerun_root"}):
                raise SchemaError(f"unexpected keys: {' '.join(sorted(extra))}")
        if "downstream" in body:
            choice, include, rerun_root = _parse_rerun_batch(body)
            batch = await state.rerun_batch(
                run, choice, include=include, rerun_root=rerun_root, user=user, changes=changes
            )
            _, new_run = state.run_store.get(batch.run_ids[0])
        else:
            new_run = await state.rerun(run, user=user, changes=changes)
    except PermissionError as exc:
        return error(str(exc), 403)
    except (SchemaError, RunError) as exc:
        return error(str(exc), 400)
    jso = runs_to_jso(request.app, ora.now(), [new_run])
    # Let UIs know to show the new run.
    jso["show_run_id"] = new_run.run_id
    if batch is not None:
        jso["rerun_batch"] = {
            "id": batch.batch_id,
            "planned": batch.planned,
            "creating": state.is_creating(batch.batch_id),
        }
    return response_json(jso)


@API.route("/runs/<run_id>/rerun_changes", methods={"GET"})
async def run_rerun_changes(request: sanic.Request, run_id: str) -> sanic.HTTPResponse:
    apsis = request.app.apsis
    try:
        _, run = apsis.run_store.get(run_id)
    except LookupError:
        return error(f"unknown run {run_id}", 404)
    changeable = get_changeable(apsis.cfg, run, request.ctx.user, apsis.get_job_program)
    return response_json(changeable)


# PUT is probably right, but run actions currently are POST only.
@API.route("/runs/<run_id>/stop", methods={"PUT", "POST"})
async def run_stop(request, run_id):
    apsis = request.app.apsis
    try:
        _, run = apsis.run_store.get(run_id)
    except LookupError:
        return error(f"unknown run {run_id}", 404)

    try:
        await apsis.stop_run(run, user=request.ctx.user)
    except RuntimeError as exc:
        return error(str(exc), 400)
    else:
        jso = runs_to_jso(request.app, ora.now(), [run])
        return response_json(jso)


# PUT is probably right, but run actions currently are POST only.
@API.route("/runs/<run_id>/signal/<signal>", methods={"PUT", "POST"})
async def run_signal(request, run_id, signal):
    apsis = request.app.apsis
    try:
        _, run = apsis.run_store.get(run_id)
    except LookupError:
        return error(f"unknown run {run_id}", 404)

    try:
        signal = to_signal(signal)
    except ValueError:
        return error(f"invalid signal: {signal}", 400)

    try:
        await apsis.send_signal(run, signal, user=request.ctx.user)
    except RuntimeError as exc:
        return error(str(exc), 400)
    else:
        return response_json({})


@API.route("/runs/<run_id>/mark/<state>", methods={"PUT", "POST"})
async def run_mark(request, run_id, state):
    try:
        apsis = request.app.apsis
        try:
            _, run = apsis.run_store.get(run_id)
        except LookupError:
            return error(f"unknown run {run_id}", 404)
        try:
            state = to_state(state)
        except ValueError as err:
            return error(str(err), status=400)

        await apsis.mark(run, state, user=request.ctx.user)
    except Exception:
        log.error("error", exc_info=True)
        raise
    return response_json({})


@API.route("/rerun_batches", methods={"GET"})
async def rerun_batches(request: sanic.Request) -> sanic.HTTPResponse:
    args = request.args.copy()
    try:
        before = _pop_arg(args, "before")
        limit = _pop_arg(args, "limit")
        limit = BATCH_PAGE_SIZE if limit is None else int(limit)
        if limit < 1:
            raise ValueError("limit must be positive")
        since = _pop_arg(args, "since")
        until = _pop_arg(args, "until")
        order = _pop_arg(args, "order")
        if order not in (None, "desc", "asc"):
            raise ValueError(f"invalid order: {order}")
        if order == "asc" and before is not None:
            raise ValueError("before is not allowed with order=asc")
        run_args = [_parse_arg(a) for a in args.pop("arg", [])]
        if any(value is None for _, value in run_args):
            raise ValueError("arg must be name=value")
        batches = request.app.apsis.get_batches(
            before,
            min(limit, MAX_BATCH_PAGE_SIZE),
            jobs=args.pop("job", []),
            states=[to_state(s) for s in args.pop("state", [])],
            user=_pop_arg(args, "user"),
            run_id=_pop_arg(args, "run_id"),
            args=run_args,
            since=None if since is None else ora.Time(since),
            until=None if until is None else ora.Time(until),
            ascending=order == "asc",
        )
    except (ValueError, OverflowError) as exc:
        return error(str(exc), 400)
    return response_json(batches)


@API.route("/rerun_batches/<batch_id>", methods={"GET"})
async def rerun_batch(request: sanic.Request, batch_id: str) -> sanic.HTTPResponse:
    try:
        since = _pop_arg(request.args.copy(), "since")
        since = None if since is None else ora.Time(since)
    except (ValueError, OverflowError) as exc:
        return error(f"invalid since: {exc}", 400)
    try:
        batch = request.app.apsis.get_batch(batch_id, since)
    except LookupError:
        return error(f"unknown rerun batch {batch_id}", 404)
    return response_json(batch)


@API.route("/rerun_batches/<batch_id>/cancel", methods={"POST"})
async def rerun_batch_cancel(request: sanic.Request, batch_id: str) -> sanic.HTTPResponse:
    try:
        run_ids = await request.app.apsis.cancel_batch(batch_id, user=request.ctx.user)
    except LookupError:
        return error(f"unknown rerun batch {batch_id}", 404)
    return response_json({"run_ids": run_ids})


@API.route("/runs/<run_id>/dependencies")
async def run_dependencies(request, run_id):
    apsis = request.app.apsis
    try:
        _, run = apsis.run_store.get(run_id)
    except LookupError:
        return error(f"unknown run {run_id}", 404)

    from apsis.cond.dependency import Dependency

    # Collect dependency job instances.
    dep_instances = [(c.job_id, c.args) for c in (run.conds or []) if isinstance(c, Dependency)]

    def get_run_ids(job_id, args):
        _, runs = apsis.run_store.query(job_id=job_id, args=args)
        return [r.run_id for r in runs]

    # Query matching runs and package up.
    deps = [
        {
            "job_id": j,
            "args": a,
            "run_ids": get_run_ids(j, a),
        }
        for j, a in dep_instances
    ]

    return response_json({run_id: deps})


@API.route("/runs/<run_id>/downstream")
async def run_downstream(request: sanic.Request, run_id: str) -> sanic.HTTPResponse:
    apsis = request.app.apsis
    try:
        _, run = apsis.run_store.get(run_id)
    except LookupError:
        return error(f"unknown run {run_id}", 404)

    tree = await apsis.get_downstream_tree(run)
    return response_json(tree.to_jso())


@API.route("/runs")
async def runs(request):
    apsis = request.app.apsis

    # Get runs from the selected interval.
    args = request.args.copy()
    # Retain blank schedule bounds so they cannot bypass validation.
    raw_args = request.get_args(keep_blank_values=True)
    for name in ("schedule_since", "schedule_until"):
        if name in raw_args:
            args[name] = raw_args[name]
    try:
        summary = to_bool(_pop_arg(args, "summary") or "False")
        run_id = args.pop("run_id", None)
        job_id = _pop_arg(args, "job_id")
        state = _pop_arg(args, "state")
        state = None if state is None else to_state(state)
        since = _pop_arg(args, "since")
        since = None if since is None else ora.Time(since)
        cursor = _parse_cursor(args)
        schedule_since, schedule_until = _parse_schedule_span_args(args)
    except ValueError as exc:
        return error(str(exc), 400)
    if job_id is not None:
        job_id = match_job_id(apsis.jobs, job_id)

    # Remainders are args to match, though strip off leading underscores, which
    # were added to avoid collision with fixed args.
    args = {n[1:] if n.startswith("_") else n: a[-1] for n, a in args.items()}

    if all(x is None for x in (run_id, job_id)):
        return error("either run_id or job_id filter is required", 400)

    when = ora.now()
    limit = PAGE_SIZE
    if run_id is not None:
        # run_id lists explicit ids so one page holds them all
        cursor = None
        limit = len(run_id)

    # one page on the loop, page size is fixed so the decode stays small
    runs, next_cursor = apsis.run_store.query_page(
        run_ids=run_id,
        job_id=job_id,
        state=state,
        since=since,
        with_args=args,
        schedule_since=schedule_since,
        schedule_until=schedule_until,
        cursor=cursor,
        limit=limit,
    )
    result = runs_to_jso(request.app, when, runs, summary=summary)
    # paging goes here not in the shared runs_to_jso
    result["paging"] = {"next": next_cursor}

    return response_json(result)


async def _send_chunked(msgs, ws, prefix):
    # Break large sets into chunks, to avoid blocking for too long.
    for chunk in apsis.lib.itr.chunks(msgs, WS_CHUNK):
        json = ujson.dumps(chunk, escape_forward_slashes=False)
        log.debug(f"{prefix} sending {len(chunk)} msgs, {len(json)} bytes")
        await ws.send(json)
        await asyncio.sleep(0)


async def _send_raw(pages: Iterable[list[str]], ws, prefix: str) -> None:
    """
    Sends pages of json messages in frames of at least `WS_RAW_CHUNK` messages,
    except the last, yielding to the event loop after each page.
    """
    chunk = []
    for page in pages:
        chunk.extend(page)
        if len(chunk) >= WS_RAW_CHUNK:
            await _send_raw_chunk(chunk, ws, prefix)
            chunk = []
        await asyncio.sleep(0)
    if chunk:
        await _send_raw_chunk(chunk, ws, prefix)


async def _send_raw_chunk(chunk: list[str], ws, prefix: str) -> None:
    json = "[" + ",".join(chunk) + "]"
    log.debug(f"{prefix} sending {len(chunk)} raw json fragments, {len(json)} bytes")
    await ws.send(json)


@API.websocket("/summary")
async def websocket_summary(request, ws):
    connect_time = time.monotonic()

    apsis = request.app.apsis

    peer = request.socket
    who = f"{peer[0]}:{peer[1]}" if peer else "unix"
    if request.ctx.user is not None:
        who += f" {request.ctx.user}"
        req_id = request.headers.get("X-Request-ID")
        if req_id is not None:
            who += f" request_id={req_id!r}"
    prefix = f"/summary {who}:"

    # request.query_args doesn't work correctly for ws endpoints?
    try:
        scope = parse_summary_scope(request.query_string, apsis.jobs)
    except ValueError as exc:
        await ws.send(ujson.dumps([{"type": "summary_error", "error": str(exc)}]))
        await ws.close(code=4400, reason="bad summary scope")
        return
    except Exception:
        log.error(f"{prefix} can't build summary scope", exc_info=True)
        await ws.send(
            ujson.dumps([{"type": "summary_error", "error": "can't build summary scope"}])
        )
        await ws.close(code=1011, reason="summary scope failed")
        return
    init = scope.init
    log.debug(f"{prefix} connected {scope}")

    predicate = make_summary_predicate(scope)
    with apsis.summary_publisher.subscription(predicate=predicate) as sub:
        try:
            if init and scope.window is not None:
                try:
                    with Timer(name=f"{prefix} send window init", print=log.debug):
                        await send_window_init(apsis, ws, scope)
                except WindowUnavailable:
                    await ws.close(code=4503, reason="run window unavailable")
                    return

            elif init and scope.scoped:
                with Timer(name=f"{prefix} send scoped init", print=log.debug):
                    await send_scoped_init(apsis, ws, scope)

            elif init:
                # Full initialization.

                with Timer(name=f"{prefix} send historical messages", print=log.debug):
                    # Send all jobs.
                    jobs = apsis.jobs.get_jobs(ad_hoc=False)
                    job_msgs = (messages.make_job(j, jobs=apsis.jobs, cfg=apsis.cfg) for j in jobs)

                    # Send all procstar agent conns.
                    try:
                        agent_server = procstar.get_agent_server()
                    except procstar.NoServerError:
                        conn_msgs = iter([])
                    else:
                        conn_msgs = (
                            messages.make_agent_conn(c) for c in agent_server.connections.values()
                        )

                    msgs = itertools.chain(job_msgs, conn_msgs)
                    await _send_chunked(msgs, ws, prefix)

                    # send run summaries for runs that existed before this websocket connection
                    await _send_raw(apsis.run_store.summaries(), ws, prefix)

            while not sub.closed:
                # Wait for the next msg, then grab all that show up in a short time.
                # This avoids sending lots of short websocket traffic.
                msgs = await asyn.anext_and_drain(sub, WS_DRAIN_TIME)
                await _send_chunked(msgs, ws, prefix)

            await ws.close()

        except websockets.ConnectionClosed:
            log.debug(f"{prefix} closed")

        except asyncio.CancelledError:
            # task is cancelled in the event of abnormal websocket closure, usually if
            # websocket close due to a ping timeout can't complete successfully
            log.warning(f"{prefix} task cancelled after {time.monotonic() - connect_time:.2f}s")
            raise
        except Exception:
            # sanic swallows stacktraces
            log.exception(f"{prefix} exception")
            raise

    log.debug(f"{prefix} done")


@API.route("/runs", methods={"POST"})
async def run_post(request):
    # FIXME: Add a way to specify the stop time.
    query = parse_query(request.query_string)
    try:
        count = int(query["count"])
    except KeyError:
        count = 1
    apsis = request.app.apsis

    # The run may either contain a job ID, or a complete job.
    jso = request.json
    if "job" in jso:
        if not apsis.cfg.get("adhoc", {}).get("enabled", False):
            return error("ad hoc jobs are disabled", 403)
        # A complete job.
        job = jso_to_job(jso["job"], None)
        job.ad_hoc = True
        request.app.apsis.jobs.add(job)
        job_id = job.job_id

    elif "job_id" in jso:
        # Just a job ID.
        job_id = match_job_id(apsis.jobs, jso["job_id"])

    else:
        return error("missing job_id or job")

    args = jso.get("args", {})
    inst = Instance(job_id, args)

    times = jso.get("times", {})
    time = times.get("schedule", "now")
    time = "now" if time == "now" else ora.Time(time)

    stop_time = times.get("stop", None)
    if stop_time is not None:
        # Either an absolute time or a duration ahead of schedule time.
        try:
            stop_time = ora.Time(stop_time)
        except ValueError:
            try:
                duration = parse_duration(stop_time)
            except ValueError:
                raise ValueError(f"invalid stop time: {stop_time}")
            else:
                stop_time = (ora.now() if time == "now" else time) + duration

    runs = (
        apsis.schedule(time, inst, stop_time=stop_time, user=request.ctx.user) for _ in range(count)
    )
    runs = await asyncio.gather(*runs)
    jso = runs_to_jso(request.app, ora.now(), runs)
    return response_json(jso)
