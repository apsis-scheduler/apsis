"""
Tests rerunning a run and its downstream instances as one rerun batch.
"""

from contextlib import closing
import os
from ora import Time
from pathlib import Path
import pytest
import sqlite3
import subprocess
import time
from typing import Any

from apsis.cmdline import format_time
from apsis.jobs import Job, Retry, dump_job
from apsis.service.client import APIError
from procstar_instance import ApsisService
from test_downstream import DATE, _job, _schedule, _service
from test_retry import _log_messages
from test_unix_socket import run_log

# -------------------------------------------------------------------------------

ARGS = {"date": DATE}


def _shell(command: str) -> dict:
    return {"type": "procstar-shell", "command": command, "group_id": "default"}


def _dep(job_id: str, *states: str) -> dict:
    dep = {"type": "dependency", "job_id": job_id}
    return dep | {"states": list(states)} if states else dep


def _pinned(job_id: str, run_id: str) -> tuple[str, str, str]:
    return "pinned_dependency", job_id, run_id


def _plain(job_id: str) -> tuple[str, str, None]:
    return "dependency", job_id, None


def _conds(run: dict) -> list[tuple[str, str | None, str | None]]:
    """Returns the type, job ID, and pinned run ID of each condition of `run`."""
    return [(c["type"], c.get("job_id"), c.get("run_id")) for c in run["conds"]]


def _retried(job: Job) -> Job:
    """Returns `job` with one retry after a second."""
    job.retry = Retry(1, 1)
    return job


def _held_program(tmp_path: Path, first_exit: int) -> tuple[dict, Path]:
    """Returns a program that exits with `first_exit` once, then runs until the returned go file exists."""
    marker, go = tmp_path / "marker", tmp_path / "go"
    # gives up after a minute
    program = _shell(
        f"if ! test -e {marker}; then touch {marker}; exit {first_exit}; fi; "
        f"for i in $(seq 600); do test -e {go} && exit 0; sleep 0.1; done; exit 1"
    )
    return program, go


def _held_service(tmp_path: Path, cfg: dict | None = None) -> tuple[ApsisService, Path]:
    """Returns a service and go file, with jobs left and right depending on source."""
    program, go = _held_program(tmp_path, 0)
    jobs = [
        _job("source", program=program),
        _job("left", "source", rerun="always"),
        _job("right", "source", rerun="always"),
    ]
    return _service(jobs, cfg), go


def _read_created(svc: ApsisService, batch_id: str) -> dict:
    """Returns the batch read once all its runs are created."""
    deadline = time.monotonic() + 60
    while (read := svc.client.get_rerun_batch(batch_id))["creating"]:
        assert time.monotonic() < deadline, f"{batch_id} is still being created"
        time.sleep(0.05)
    return read


def _run_ids(svc: ApsisService, batch: dict) -> list[str]:
    """Returns the run IDs of a rerun reply's `batch`, in the order they were created."""
    return [r["run_id"] for r in _read_created(svc, batch["id"])["runs"]]


def _rerun_batch(svc: ApsisService, run_id: str, choice: str, **kw_args: Any) -> dict:
    """Reruns `run_id` as a batch and returns the batch read once all its runs are created."""
    return _read_created(
        svc, svc.client.rerun_batch(run_id, choice, **kw_args)["rerun_batch"]["id"]
    )


def _wait_running(svc: ApsisService, run_id: str) -> None:
    svc.wait_run(run_id, wait_states=("new", "scheduled", "waiting", "starting"))


def _answer(svc: ApsisService, reply: bytes, *argv: str) -> tuple[int, list[str]]:
    """Runs `apsis` on a terminal and types `reply` at its question."""
    terminal, stdin = os.openpty()
    try:
        os.write(terminal, reply)
        code, out = svc.run_apsis_cmd(*argv, stdin=stdin)
    finally:
        os.close(terminal)
        os.close(stdin)
    return code, out.decode().splitlines()


def test_failed_chain(tmp_path: Path) -> None:
    program, go = _held_program(tmp_path, 1)
    jobs = [
        _job("fetch", program=program),
        _job("load", "fetch"),
        _job("report", "load"),
        _job("extra", "fetch"),
    ]
    svc = _service(jobs)
    with svc, svc.agent():
        fetch, load, report, extra = (_schedule(svc, j.job_id) for j in jobs)
        svc.wait_run(fetch)
        for run_id in (load, report, extra):
            svc.client.skip(run_id)

        # extra didn't succeed either but isn't named
        include = [{"job_id": j, "args": ARGS} for j in ("load", "report")]
        res = svc.client.rerun_batch(fetch, "not-succeeded", include=include)

        new_fetch = res["show_run_id"]
        batch_id = f"b{new_fetch[1:]}"
        creating = res["rerun_batch"]["creating"]
        assert res["rerun_batch"] == {"id": batch_id, "planned": 3, "creating": creating}
        assert list(res["runs"]) == [new_fetch]
        run_ids = _run_ids(svc, res["rerun_batch"])
        _, new_load, new_report = run_ids
        assert svc.get_run(new_load)["state"] == "waiting"
        go.touch()

        runs = {r: svc.wait_run(r) for r in run_ids}
        assert [r["state"] for r in runs.values()] == ["success"] * 3
        for up, down in ((new_fetch, new_load), (new_load, new_report)):
            assert Time(runs[down]["times"]["running"]) >= Time(runs[up]["times"]["success"])
        assert list(svc.client.get_job_runs("extra")) == [extra]

        assert _conds(runs[new_load]) == [_pinned("fetch", new_fetch)]
        assert runs[new_load]["meta"]["rerun_batch"] == {"id": batch_id, "pinned": [new_fetch]}
        header = runs[new_fetch]["meta"]["rerun_batch"]
        log = _log_messages(svc, new_load)
        assert f"scheduled as rerun of {load}" in log
        assert f"in rerun batch {batch_id}, waits on {new_fetch}" in log
        assert f"waiting until: dependency fetch(date={DATE}) run {new_fetch} is success" in log

        # pinned runs are still dependents in the tree, with the waits read back from the db
        tree = svc.client.get_run_downstream(new_fetch)
        assert new_load in tree["instances"][1]["run_ids"]

        svc.restart()
        assert svc.get_run(new_fetch)["meta"]["rerun_batch"] == header


def test_skip_chain() -> None:
    program = _shell("exit 1")
    jobs = [_job("fetch", program=program), _job("load", "fetch"), _job("report", "load")]
    # raises on every run it fires for, which shows in the run's log
    action = {
        "type": "apsis.actions.test.CheckLabelAction",
        "label": "missing",
        "if": {"states": ["failure", "error"]},
    }
    svc = _service(jobs, {"action": action})
    with svc, svc.agent():
        fetch, load, report = (_schedule(svc, j.job_id) for j in jobs)
        svc.wait_run(fetch)
        for run_id in (load, report):
            svc.client.skip(run_id)

        batch = _rerun_batch(svc, fetch, "not-succeeded")

        new_fetch, new_load, new_report = (r["run_id"] for r in batch["runs"])
        for down, up, job_id, state in (
            (new_load, new_fetch, "fetch", "failure"),
            (new_report, new_load, "load", "skipped"),
        ):
            run = svc.wait_run(down)
            assert run["state"] == "skipped"
            reason = f"upstream run {up} of {job_id}(date={DATE}) is {state}"
            assert run["meta"]["state_reason"] == reason
            log = _log_messages(svc, down)
            assert reason in log
            assert "error: run missing label: missing" not in log
        assert "error: run missing label: missing" in _log_messages(svc, new_fetch)


def test_skip_after_last_retry(tmp_path: Path) -> None:
    # fails while the fail file exists
    fail = tmp_path / "fail"
    jobs = [
        _retried(_job("source", program=_shell(f"test ! -e {fail}"))),
        _job("strict", "source", rerun="always"),
        _job("tolerant", conds=[_dep("source", "success", "failure")], rerun="always"),
    ]
    svc = _service(jobs)
    with svc, svc.agent():
        source, strict, tolerant = (_schedule(svc, j.job_id) for j in jobs)
        for run_id in (source, strict, tolerant):
            assert svc.wait_run(run_id)["state"] == "success"
        fail.touch()

        batch = _rerun_batch(svc, source, "everything")

        new_source, new_strict, new_tolerant = [r["run_id"] for r in batch["runs"]][:3]
        strict_run = svc.wait_run(new_strict)
        tolerant_run = svc.wait_run(new_tolerant)
        retry_id = svc.get_run(new_source)["meta"]["retry"]["next"]
        last = svc.get_run(retry_id)
        assert last["state"] == "failure"
        # an old success of source doesn't count
        assert strict_run["state"] == "skipped"
        assert _conds(strict_run) == [_pinned("source", new_source)]
        assert strict_run["meta"]["state_reason"].startswith(f"upstream run {retry_id} of source(")
        assert Time(strict_run["times"]["skipped"]) >= Time(last["times"]["failure"])
        assert tolerant_run["state"] == "success"
        # accepted states survive being stored and read back
        assert tolerant_run["conds"][0]["states"] == ["success", "failure"]
        assert Time(tolerant_run["times"]["running"]) >= Time(last["times"]["failure"])


def test_marked_while_retry_pending() -> None:
    source = _job("source", program=_shell("exit 1"))
    # the retry isn't due while the test runs
    source.retry = Retry(1, 300)
    jobs = [source, _job("child", "source", rerun="always")]
    svc = _service(jobs)
    with svc, svc.agent():
        old_source, old_child = (_schedule(svc, j.job_id) for j in jobs)
        svc.wait_run(old_source)
        svc.client.skip(old_child)
        # a pending retry is a run in flight
        svc.client.skip(svc.get_run(old_source)["meta"]["retry"]["next"])
        batch = _rerun_batch(svc, old_source, "not-succeeded")
        new_source, new_child = [r["run_id"] for r in batch["runs"]][:2]
        # the wait has moved on to the retry once the failure shows
        svc.wait_run(new_source)
        retry_id = svc.get_run(new_source)["meta"]["retry"]["next"]

        svc.client.mark(new_source, "success")
        svc.client.skip(retry_id)

        assert svc.wait_run(new_child)["state"] == "success"


def test_retries_in_batch(tmp_path: Path) -> None:
    def flaky(name: str) -> dict:
        """Returns a program that fails once if the file `name` exists."""
        path = tmp_path / name
        return _shell(f"if test -e {path}; then rm {path}; exit 1; fi")

    jobs = [
        _retried(_job("source", program=flaky("source"))),
        _retried(_job("child", "source", program=flaky("child"), rerun="always")),
        _job("leaf", "child", rerun="always"),
    ]
    svc = _service(jobs)
    with svc, svc.agent():
        source, child, leaf = (_schedule(svc, j.job_id) for j in jobs)
        for run_id in (source, child, leaf):
            assert svc.wait_run(run_id)["state"] == "success"
        (tmp_path / "source").touch()
        (tmp_path / "child").touch()

        batch = _rerun_batch(svc, source, "everything")

        new_source, new_child, new_leaf = [r["run_id"] for r in batch["runs"]][:3]
        leaf_run = svc.wait_run(new_leaf)
        assert leaf_run["state"] == "success"
        source_retry, child_retry = (
            svc.get_run(r)["meta"]["retry"]["next"] for r in (new_source, new_child)
        )
        run = svc.get_run(child_retry)
        assert run["state"] == "success"
        assert Time(leaf_run["times"]["running"]) >= Time(run["times"]["success"])
        assert _conds(run) == [_pinned("source", new_source)]
        assert [svc.get_run(r)["meta"]["rerun_batch"] for r in (source_retry, child_retry)] == [
            {"id": batch["id"]},
            {"id": batch["id"], "pinned": [new_source]},
        ]
        header = svc.get_run(new_source)["meta"]["rerun_batch"]
        read = svc.client.get_rerun_batch(batch["id"])
        assert [(r["run_id"], r["pinned"]) for r in read["runs"]] == [
            (new_source, []),
            (new_child, [new_source]),
            (new_leaf, [new_child]),
            (source_retry, []),
            (child_retry, [new_source]),
        ]
        assert read["counts"] == {"failure": 2, "success": 3}
        # retries carry the id in their summaries
        assert [r["rerun_batch"]["id"] for r in read["runs"][1:]] == [batch["id"]] * 4

        # a rerun by a person doesn't join the batch
        rerun = svc.client.rerun(new_child)
        assert "rerun_batch" not in rerun["meta"]
        svc.wait_run(rerun["run_id"])
        assert svc.get_run(new_source)["meta"]["rerun_batch"] == header


def test_creation_order() -> None:
    jobs = [
        _job("source"),
        _job("outside"),
        _job("left", "source", rerun="always"),
        _job("right", "left", rerun="always"),
        _job("join", "source", "right", "right", "outside", rerun="always"),
    ]
    with _service(jobs) as svc:
        source = _schedule(svc, "source")
        for job_id in ("outside", "left", "right", "join"):
            svc.wait_run(_schedule(svc, job_id))

        batch = svc.client.rerun_batch(source, "everything")["rerun_batch"]

        runs = [svc.wait_run(r) for r in _run_ids(svc, batch)]
        assert [r["job_id"] for r in runs] == ["source", "left", "right", "join"]
        assert [r["state"] for r in runs] == ["success"] * 4
        new = {r["job_id"]: r["run_id"] for r in runs}
        assert _conds(runs[3]) == [
            _pinned("source", new["source"]),
            _pinned("right", new["right"]),
            _pinned("right", new["right"]),
            _plain("outside"),
        ]
        waits = f"waits on {new['source']}, {new['right']}"
        assert f"in rerun batch {batch['id']}, {waits}" in _log_messages(svc, new["join"])


def test_reload_and_restart() -> None:
    never = {"type": "const", "value": False}
    always = {"type": "const", "value": True}
    jobs = [
        _job("source", conds=[never]),
        _job("kept", "source", rerun="always"),
        _job("dropped", "source", rerun="always"),
    ]
    with _service(jobs) as svc:
        source = _schedule(svc, "source")
        svc.client.start(source)
        for job_id in ("kept", "dropped"):
            svc.wait_run(_schedule(svc, job_id))
        batch = svc.client.rerun_batch(source, "everything")["rerun_batch"]
        new_source, new_dropped, new_kept = _run_ids(svc, batch)

        dump_job(svc.jobs_dir, _job("kept", "source", conds=[always], rerun="always"))
        dump_job(svc.jobs_dir, _job("dropped", rerun="always"))
        svc.client.reload_jobs()

        # without the dependency nothing is left to wait for
        dropped = svc.wait_run(new_dropped)
        assert dropped["state"] == "success"
        assert dropped["meta"]["rerun_batch"] == {"id": batch["id"]}
        run = svc.get_run(new_kept)
        assert run["state"] == "waiting"
        assert _conds(run) == [_pinned("source", new_source), ("const", None, None)]

        # a change made while apsis is down is applied by the restart
        svc.stop_serve()
        dump_job(svc.jobs_dir, _job("kept", "source", rerun="always"))
        svc.start_serve()
        svc.wait_for_serve()

        run = svc.get_run(new_kept)
        assert run["state"] == "waiting"
        assert _conds(run) == [_pinned("source", new_source)]
        svc.client.start(new_source)
        assert svc.wait_run(new_kept)["state"] == "success"


def test_requests_and_root_left_out() -> None:
    jobs = [_job("source"), _job("child", "source")]
    with _service(jobs) as svc:
        source = _schedule(svc, "source")
        child = _schedule(svc, "child")
        svc.wait_run(child)
        url = f"/api/v1/runs/{source}/rerun"

        with svc.http_client() as client:
            for content in (b'["downstream"]', b'"everything"', b"{"):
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
                assert message in res.json()["error"]
            assert list(svc.client.get_job_runs("source")) == [source]
            assert list(svc.client.get_job_runs("child")) == [child]

            # without a choice it's a plain rerun
            for kwargs in ({}, {"json": {"rerun_root": False}}):
                res = client.post(url, **kwargs).json()
                assert set(res) == {"when", "runs", "show_run_id"}
                (run,) = res["runs"].values()
                assert "rerun_batch" not in run["meta"]
        assert list(svc.client.get_job_runs("child")) == [child]

        svc.client.mark(child, "failure")
        # an empty include names nothing downstream, leaving only the run itself
        with pytest.raises(APIError, match="nothing to rerun"):
            svc.client.rerun_batch(source, "not-succeeded", include=[], rerun_root=False)
        batch = svc.client.rerun_batch(source, "not-succeeded", include=[])["rerun_batch"]
        (new_source,) = _run_ids(svc, batch)
        assert svc.wait_run(new_source)["job_id"] == "source"
        assert list(svc.client.get_job_runs("child")) == [child]

        roots = set(svc.client.get_job_runs("source"))
        batch = svc.client.rerun_batch(source, "not-succeeded", rerun_root=False)["rerun_batch"]

        (new_child,) = _run_ids(svc, batch)
        run = svc.wait_run(new_child)
        assert run["state"] == "success"
        assert _conds(run) == [_plain("source")]
        assert set(svc.client.get_job_runs("source")) == roots


def test_refused_while_in_flight() -> None:
    never = {"type": "const", "value": False}
    jobs = [_job("source", conds=[never]), _job("child", "source")]
    with _service(jobs) as svc, svc.http_client() as client:
        source = _schedule(svc, "source")
        child = _schedule(svc, "child")
        svc.client.skip(child)
        url = f"/api/v1/runs/{source}/rerun"

        def assert_refused(message: str) -> None:
            runs = [list(svc.client.get_job_runs(j.job_id)) for j in jobs]
            for rerun_root in (True, False):
                body = {"downstream": "everything", "rerun_root": rerun_root}
                res = client.post(url, json=body)
                assert res.status_code == 400
                assert res.json() == {"error": f"source(date={DATE}) {message}"}
            assert [list(svc.client.get_job_runs(j.job_id)) for j in jobs] == runs

        # the run asked about is the one in flight
        assert_refused(f"has a run in flight, {source}")

        svc.client.skip(source)
        batch = _rerun_batch(svc, source, "everything")
        assert_refused(f"is already being rerun in rerun batch {batch['id']}")

        # a plain rerun isn't checked
        res = client.post(url).json()
        assert set(res) == {"when", "runs", "show_run_id"}
        assert list(res["runs"]) == [res["show_run_id"]]


def test_cli(capfd: pytest.CaptureFixture[str]) -> None:
    jobs = [_job("source"), _job("child", "source", rerun="always")]
    with _service(jobs) as svc:
        source = _schedule(svc, "source")
        child = _schedule(svc, "child")
        svc.wait_run(child)
        rerun = ("rerun", source, "--downstream", "everything")

        code, lines = _answer(svc, b"n\n", *rerun)
        assert code == 1
        assert lines[-1].startswith("rerun the run and 1 dependent?")
        assert list(svc.client.get_job_runs("child")) == [child]

        capfd.readouterr()
        code, lines = _answer(svc, b"n\n", *rerun, "--format", "json")
        # stdout is left for the formatted output
        assert (code, lines) == (1, [])
        assert "rerun the run and 1 dependent?" in capfd.readouterr().err

        code, lines = _answer(svc, b"y\n", *rerun)
        assert code == 0
        (new_child,) = set(svc.client.get_job_runs("child")) - {child}
        (new_source,) = set(svc.client.get_job_runs("source")) - {source}
        assert lines[-2].endswith(f"started rerun batch b{new_source[1:]} with 2 runs")
        assert lines[-1] == f"run apsis batch b{new_source[1:]} to view"
        svc.wait_run(new_child)

        sources = set(svc.client.get_job_runs("source"))
        batch = svc.run_apsis_json(*rerun, "--downstream-only", "--yes")
        # a batch of one run has been created by the time it has its id
        assert batch == {"id": batch["id"], "planned": 1, "creating": False}
        (newest,) = _run_ids(svc, batch)
        assert batch["id"] == f"b{newest[1:]}"
        assert svc.get_run(newest)["job_id"] == "child"
        assert set(svc.client.get_job_runs("source")) == sources


def test_cancel_batch(tmp_path: Path) -> None:
    svc, go = _held_service(tmp_path, {"proxy_auth": {"enabled": True}})
    svc.user = "alice"
    with svc, svc.agent(), svc.http_client() as client:

        def schedule(job_id: str) -> str:
            res = client.post("/api/v1/runs", json={"job_id": job_id, "args": ARGS})
            (run_id,) = res.json()["runs"]
            svc.wait_run(run_id)
            return run_id

        source, _, _ = (schedule(j) for j in ("source", "left", "right"))
        res = client.post(f"/api/v1/runs/{source}/rerun", json={"downstream": "everything"}).json()
        batch_id = res["rerun_batch"]["id"]
        url = f"/api/v1/rerun_batches/{batch_id}"
        # the service's client sends no user, which proxy auth refuses
        while (read := client.get(url).json())["creating"]:
            time.sleep(0.05)
        run_ids = [r["run_id"] for r in read["runs"]]
        new_source, left, right = run_ids
        _wait_running(svc, new_source)

        read = client.get(url).json()

        header = svc.get_run(new_source)["meta"]["rerun_batch"]
        assert {k: v for k, v in read.items() if k not in ("runs", "as_of")} == {
            "id": batch_id,
            "user": "alice",
            "time": header["time"],
            "run_id": source,
            "job_id": "source",
            "args": ARGS,
            "choice": "everything",
            "planned": 3,
            "changed": [],
            "creating": False,
            "counts": {"running": 1, "waiting": 2},
        }
        assert [(r["run_id"], r["job_id"], r["args"], r["state"]) for r in read["runs"]] == [
            (new_source, "source", ARGS, "running"),
            (left, "left", ARGS, "waiting"),
            (right, "right", ARGS, "waiting"),
        ]
        assert [r["pinned"] for r in read["runs"]] == [[], [new_source], [new_source]]
        svc.restart()
        restarted = client.get(url).json()
        assert restarted | {"as_of": read["as_of"]} == read
        # only the runs that change after the last read come back
        since = {"since": restarted["as_of"]}
        assert client.get(url, params=since).json()["runs"] == []

        res = client.post(f"{url}/cancel")

        assert res.json() == {"run_ids": [right, left]}
        later = client.get(url, params=since).json()
        assert [r["run_id"] for r in later["runs"]] == [left, right]
        assert [svc.get_run(r)["state"] for r in run_ids] == ["running", "skipped", "skipped"]
        for run_id in (left, right):
            assert f"cancelled rerun batch {batch_id} by alice" in run_log(client, run_id)
        assert f"scheduled as rerun of {source} by alice" in run_log(client, new_source)
        assert client.post(f"{url}/cancel").json() == {"run_ids": []}

        # not a plain number, no such run, a later run of the batch, and a run outside any batch
        odd = ("x", new_source, f"b0{new_source[1:]}", "b" + "9" * 30)
        for unknown in (*odd, "b999", f"b{left[1:]}", f"b{source[1:]}"):
            path = f"/api/v1/rerun_batches/{unknown}"
            for res in (client.get(path), client.post(f"{path}/cancel")):
                assert res.status_code == 404
                assert res.json() == {"error": f"unknown rerun batch {unknown}"}

        go.touch()
        assert svc.wait_run(new_source)["state"] == "success"


def test_list_batches() -> None:
    svc = _service([_job("source")])
    with svc, svc.http_client() as client:
        source = _schedule(svc, "source")
        svc.wait_run(source)
        older, newer = (_rerun_batch(svc, source, "everything")["id"] for _ in range(2))

        res = client.get("/api/v1/rerun_batches", params={"before": newer, "limit": 1}).json()

        assert ([b["id"] for b in res["batches"]], res["more"]) == ([older], False)
        res = client.get("/api/v1/rerun_batches", params={"limit": 1}).json()
        assert ([b["id"] for b in res["batches"]], res["more"]) == ([newer], True)
        # the server takes what the command line asks for the newest with
        res = svc.run_apsis_json("batches")
        assert [b["id"] for b in res["batches"]] == [newer, older]


def test_without_the_batch_indexes() -> None:
    svc = _service([_job("source"), _job("child", "source")])
    with svc, svc.http_client() as client:
        source = _schedule(svc, "source")
        svc.wait_run(_schedule(svc, "child"))
        batch_id = _rerun_batch(svc, source, "everything")["id"]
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


def test_cli_batch(tmp_path: Path) -> None:
    svc, go = _held_service(tmp_path)
    with svc, svc.agent():
        source, left, right = (_schedule(svc, j) for j in ("source", "left", "right"))
        for run_id in (source, left, right):
            svc.wait_run(run_id)
        batch = _rerun_batch(svc, source, "everything")
        new_source, new_left, new_right = (r["run_id"] for r in batch["runs"])
        _wait_running(svc, new_source)
        started = format_time(batch["time"])
        read = svc.client.get_rerun_batch(batch["id"])
        since = svc.client.get_rerun_batch(batch["id"], since=read["as_of"])
        assert (len(read["runs"]), since["runs"]) == (3, [])
        command = ("batch", batch["id"])
        shown = [
            f"rerun batch {batch['id']}: all dependents of {source} at {started}",
            "2 waiting, 1 running",
            f"[»] {new_source} source(date={DATE}) running",
            f"  [|] {new_left} left(date={DATE}) waiting",
            f"  [|] {new_right} right(date={DATE}) waiting",
        ]
        question = f"skip 2 scheduled and waiting runs of rerun batch {batch['id']}? [y/n] (n): "

        code, out = svc.run_apsis_cmd(*command)
        assert (code, out.decode().splitlines()) == (0, shown)

        code, lines = _answer(svc, b"n\n", *command, "--cancel")
        assert (code, lines) == (1, [*shown, question])
        assert svc.get_run(new_left)["state"] == "waiting"

        # the question needs a terminal, and --yes means nothing without --cancel
        for flags in (["--cancel"], ["--yes"]):
            code, _ = svc.run_apsis_cmd(*command, *flags, stdin=subprocess.DEVNULL)
            assert code == 2
        assert svc.get_run(new_left)["state"] == "waiting"

        code, lines = _answer(svc, b"y\n", *command, "--cancel")
        assert (code, lines) == (0, [*shown, f"{question}skipped 2 runs"])

        code, out = svc.run_apsis_cmd(*command, "--cancel", "--yes")
        assert code == 0
        assert out.decode().splitlines()[-1] == "no runs to skip"

        code, out = svc.run_apsis_cmd("batch", "b999")
        assert code == 1
        assert "unknown rerun batch b999" in out.decode()

        go.touch()
        assert svc.wait_run(new_source)["state"] == "success"
