"""
Tests rerunning a run and its downstream instances as one rerun batch.
"""

from contextlib import closing
from ora import Time
import os
from pathlib import Path
import sqlite3
import subprocess
import time
from typing import Any

from apsis.jobs import Job, Retry, dump_job
from procstar_instance import ApsisService
from test_downstream import DATE, _job, _schedule, _service
from test_retry import _log_messages
from test_unix_socket import run_log

# -------------------------------------------------------------------------------

ARGS = {"date": DATE}


def _retried(job_id: str, delay: int) -> Job:
    """Returns a job that fails and is retried once after `delay` seconds."""
    job = _job(job_id, program={"type": "no-op", "success": False})
    job.retry = Retry(1, delay)
    return job


def _conds(run: dict) -> list[tuple[str, str | None]]:
    """Returns the type and pinned run ID of each condition of `run`."""
    return [(c["type"], c.get("run_id")) for c in run["conds"]]


def _read_created(svc: ApsisService, batch_id: str) -> dict:
    """Returns the batch read once all its runs are created."""
    deadline = time.monotonic() + 60
    with svc.http_client() as client:
        while (read := client.get(f"/api/v1/rerun_batches/{batch_id}").json())["creating"]:
            assert time.monotonic() < deadline, f"{batch_id} is still being created"
            time.sleep(0.05)
    return read


def _rerun_batch(
    svc: ApsisService, run_id: str, choice: str, **kw_args: Any
) -> tuple[str, dict[str, str]]:
    """Reruns `run_id` as a batch and returns its ID and the new run ID of each job."""
    batch_id = svc.client.rerun_batch(run_id, choice, **kw_args)["rerun_batch"]["id"]
    runs = _read_created(svc, batch_id)["runs"]
    # reversed so a job's retry doesn't replace the run it retries
    return batch_id, {r["job_id"]: r["run_id"] for r in reversed(runs)}


def test_failed_chain(tmp_path: Path) -> None:
    # fetch fails until the fixed file exists
    fixed = tmp_path / "fixed"
    program = {"type": "procstar-shell", "command": f"test -e {fixed}", "group_id": "default"}
    svc = _service([_job("fetch", program=program), _job("load", "fetch"), _job("extra", "fetch")])
    with svc, svc.agent():
        fetch, load, extra = (_schedule(svc, j) for j in ("fetch", "load", "extra"))
        svc.wait_run(fetch)
        for run_id in (load, extra):
            svc.client.skip(run_id)
        fixed.touch()

        # extra didn't succeed either but isn't named
        include = [{"job_id": "load", "args": ARGS}]
        batch_id, new = _rerun_batch(svc, fetch, "not-succeeded", include=include)

        new_fetch, new_load = new["fetch"], new["load"]
        run = svc.wait_run(new_load)
        assert run["state"] == "success"
        assert Time(run["times"]["running"]) >= Time(svc.get_run(new_fetch)["times"]["success"])
        assert _conds(run) == [("pinned_dependency", new_fetch)]
        assert list(svc.client.get_job_runs("extra")) == [extra]
        log = _log_messages(svc, new_load)
        assert f"in rerun batch {batch_id}, waits on {new_fetch}" in log
        assert f"waiting until: dependency fetch(date={DATE}) run {new_fetch} is success" in log


def test_skip_after_last_retry() -> None:
    states = ["success", "failure"]
    jobs = [
        _retried("source", 1),
        _job("strict", "source"),
        _job("tolerant", conds=[{"type": "dependency", "job_id": "source", "states": states}]),
    ]
    with _service(jobs) as svc:
        source, strict, tolerant = (_schedule(svc, j.job_id) for j in jobs)
        svc.client.skip(strict)
        svc.wait_run(tolerant)

        batch_id, new = _rerun_batch(svc, source, "everything")

        strict_run, tolerant_run = (svc.wait_run(new[j]) for j in ("strict", "tolerant"))
        retry_id = svc.get_run(new["source"])["meta"]["retry"]["next"]
        last = svc.get_run(retry_id)
        assert strict_run["state"] == "skipped"
        assert strict_run["meta"]["state_reason"].startswith(f"upstream run {retry_id} of source(")
        assert tolerant_run["state"] == "success"
        # accepted states survive being stored and read back
        assert tolerant_run["conds"][0]["states"] == states
        assert Time(tolerant_run["times"]["running"]) >= Time(last["times"]["failure"])
        # the retry joins the batch, and a rerun by a person doesn't
        assert last["meta"]["rerun_batch"] == {"id": batch_id}
        assert "rerun_batch" not in svc.client.rerun(new["strict"])["meta"]


def test_marked_while_retry_pending() -> None:
    # the retry isn't due while the test runs
    jobs = [_retried("source", 300), _job("child", "source")]
    with _service(jobs) as svc:
        source, child = (_schedule(svc, j.job_id) for j in jobs)
        svc.wait_run(source)
        svc.client.skip(child)
        # a pending retry is a run in flight
        svc.client.skip(svc.get_run(source)["meta"]["retry"]["next"])
        _, new = _rerun_batch(svc, source, "not-succeeded")
        new_source, new_child = new["source"], new["child"]
        # the wait has moved on to the retry once the failure shows
        svc.wait_run(new_source)
        retry_id = svc.get_run(new_source)["meta"]["retry"]["next"]

        svc.client.mark(new_source, "success")
        svc.client.skip(retry_id)

        assert svc.wait_run(new_child)["state"] == "success"


def test_reload_and_restart() -> None:
    never, always = ({"type": "const", "value": v} for v in (False, True))
    jobs = [
        _job("source", conds=[never]),
        _job("kept", "source"),
        _job("dropped", "source"),
    ]
    with _service(jobs) as svc:
        source, kept, dropped = (_schedule(svc, j.job_id) for j in jobs)
        for run_id in (source, kept, dropped):
            svc.client.skip(run_id)
        batch_id, new = _rerun_batch(svc, source, "everything")
        new_source, new_dropped, new_kept = (new[j] for j in ("source", "dropped", "kept"))

        dump_job(svc.jobs_dir, _job("kept", "source", conds=[always]))
        dump_job(svc.jobs_dir, _job("dropped"))
        svc.client.reload_jobs()

        # without the dependency nothing is left to wait for
        run = svc.wait_run(new_dropped)
        assert run["state"] == "success"
        assert run["meta"]["rerun_batch"] == {"id": batch_id}
        run = svc.get_run(new_kept)
        assert run["state"] == "waiting"
        assert _conds(run) == [("pinned_dependency", new_source), ("const", None)]

        # a change made while apsis is down is applied by the restart
        svc.stop_serve()
        dump_job(svc.jobs_dir, _job("kept", "source"))
        svc.start_serve()
        svc.wait_for_serve()

        assert _conds(svc.get_run(new_kept)) == [("pinned_dependency", new_source)]
        svc.client.start(new_source)
        assert svc.wait_run(new_kept)["state"] == "success"


def test_bad_requests() -> None:
    with _service([_job("source"), _job("child", "source")]) as svc, svc.http_client() as client:
        source = _schedule(svc, "source")
        svc.wait_run(_schedule(svc, "child"))
        url = f"/api/v1/runs/{source}/rerun"

        for content in (b'"everything"', b"{"):
            res = client.post(url, content=content)
            assert res.status_code == 400
            assert res.json() == {"error": "request body must be a JSON object"}
        for body, message in (
            ({"downstream": "always"}, "unknown downstream choice: always"),
            ({"downstream": "everything", "include": [{"job_id": "child"}]}, "include must be"),
            ({"downstream": "everything", "include": None}, "include must be"),
            ({"downstream": "everything", "rerun_root": "no"}, "rerun_root must be a boolean"),
            ({"downstream": "everything", "exclude": []}, "unexpected keys: exclude"),
            ({"downstream": "not-succeeded", "rerun_root": False}, "nothing to rerun"),
        ):
            res = client.post(url, json=body)
            assert res.status_code == 400
            assert message in res.json()["error"], body
        assert list(svc.client.get_job_runs("source")) == [source]


def test_cancel_batch() -> None:
    jobs = [_job("source", conds=[{"type": "const", "value": False}]), _job("child", "source")]
    svc = _service(jobs, {"proxy_auth": {"enabled": True}})
    svc.user = "alice"
    with svc, svc.http_client() as client:
        # the service's client sends no user, which proxy auth refuses
        olds = []
        for job_id in ("source", "child"):
            res = client.post("/api/v1/runs", json={"job_id": job_id, "args": ARGS})
            olds += res.json()["runs"]
        for run_id in olds:
            client.post(f"/api/v1/runs/{run_id}/skip")
        source = olds[0]
        res = client.post(f"/api/v1/runs/{source}/rerun", json={"downstream": "everything"})
        batch_id = res.json()["rerun_batch"]["id"]

        read = _read_created(svc, batch_id)

        new_source, new_child = (r["run_id"] for r in read["runs"])
        header = (read["user"], read["run_id"], read["job_id"], read["args"])
        assert header == ("alice", source, "source", ARGS)
        url = f"/api/v1/rerun_batches/{batch_id}"
        assert client.post(f"{url}/cancel").json() == {"run_ids": [new_child, new_source]}
        assert [svc.get_run(r)["state"] for r in (new_source, new_child)] == ["skipped"] * 2
        assert f"cancelled rerun batch {batch_id} by alice" in run_log(client, new_child)

        # not a plain number, too big, no such run, and a later run of the batch
        for unknown in ("x", "b" + "9" * 30, "b999", f"b{new_child[1:]}"):
            path = f"/api/v1/rerun_batches/{unknown}"
            for res in (client.get(path), client.post(f"{path}/cancel")):
                assert res.status_code == 404
                assert res.json() == {"error": f"unknown rerun batch {unknown}"}


def test_without_the_batch_indexes() -> None:
    svc = _service([_job("source"), _job("child", "source")])
    with svc, svc.http_client() as client:
        source = _schedule(svc, "source")
        svc.wait_run(_schedule(svc, "child"))
        batch_id, _ = _rerun_batch(svc, source, "everything")
        svc.stop_serve()
        with closing(sqlite3.connect(svc.db_path)) as db:
            db.execute("DROP INDEX idx_run_summary_batch_start")
            db.execute("DROP INDEX idx_run_summary_batch_member")
        svc.start_serve()
        svc.wait_for_serve()
        url = f"/api/v1/runs/{source}/rerun"

        refused = (
            client.post(url, json={"downstream": "everything"}),
            client.get(f"/api/v1/rerun_batches/{batch_id}"),
            client.get("/api/v1/rerun_batches"),
            client.post(f"/api/v1/rerun_batches/{batch_id}/cancel"),
        )

        error = "rerun batches need the database migrated with scripts/migrate-db.py"
        assert [(r.status_code, r.json()) for r in refused] == [(400, {"error": error})] * 4
        off = "rerun batches are off until scripts/migrate-db.py is run"
        (line,) = [l for l in svc.log_path.read_text().splitlines() if off in l]
        # the log names the level by its first letter
        assert line.split()[2] == "W"
        assert client.post(url).status_code == 200
        tree = svc.client.get_run_downstream(source)
        assert [n["job_id"] for n in tree["instances"]] == ["child"]


# -------------------------------------------------------------------------------


def test_cli_rerun_batch() -> None:
    never = {"type": "const", "value": False}
    jobs = [_job("source"), _job("child", "source", conds=[never]), _job("done", "source")]
    with _service(jobs) as svc:
        child, done = _schedule(svc, "child"), _schedule(svc, "done")
        svc.client.skip(child)
        svc.client.skip(done)
        source = _schedule(svc, "source")
        svc.wait_run(source)
        rerun = ("rerun", source, "--downstream", "not-succeeded")

        code, out = svc.run_apsis_cmd(*rerun, "--dry-run")
        summary = "2 of 2 dependents would be rerun with not-succeeded, 2 with everything"
        assert (code, out.decode().splitlines()[-1]) == (0, summary)
        tree = svc.run_apsis_json(*rerun, "--dry-run")
        assert tree == svc.client.get_run_downstream(source)
        # a dry run creates no runs
        assert list(svc.client.get_job_runs("child")) == [child]

        batch = svc.run_apsis_json(*rerun, "--downstream-only", "--yes")
        _read_created(svc, batch["id"])
        (new_child,) = set(svc.client.get_job_runs("child")) - {child}
        (new_done,) = set(svc.client.get_job_runs("done")) - {done}
        svc.wait_run(new_done)
        assert list(svc.client.get_job_runs("source")) == [source]

        code, out = svc.run_apsis_cmd("batch", batch["id"])
        assert code == 0
        assert f"[|] {new_child} child(date={DATE}) waiting" in out.decode().splitlines()
        # the server takes what the command line asks for the newest with
        assert [b["id"] for b in svc.run_apsis_json("batches")["batches"]] == [batch["id"]]
        # --yes means nothing without --cancel, and only a terminal can be asked
        for flag in ("--yes", "--cancel"):
            code, _ = svc.run_apsis_cmd("batch", batch["id"], flag, stdin=subprocess.DEVNULL)
            assert code == 2
        # the question counts only the scheduled and waiting runs
        terminal, stdin = os.openpty()
        os.write(terminal, b"n\n")
        code, out = svc.run_apsis_cmd("batch", batch["id"], "--cancel", stdin=stdin)
        os.close(terminal)
        os.close(stdin)
        question = f"skip 1 scheduled and waiting runs of rerun batch {batch['id']}? [y/n] (n): "
        assert (code, out.decode().splitlines()[-1]) == (1, question)
        for last in ("skipped 1 run", "no runs to skip"):
            code, out = svc.run_apsis_cmd("batch", batch["id"], "--cancel", "--yes")
            assert (code, out.decode().splitlines()[-1]) == (0, last)

        # several runs at once are plain reruns
        code, out = svc.run_apsis_cmd("rerun", source, new_child)
        new = set(svc.client.get_job_runs("source")) | set(svc.client.get_job_runs("child"))
        new -= {source, child, new_child}
        assert (code, len(new)) == (0, 2)
        assert all(f"run {r} " in out.decode() for r in new)
