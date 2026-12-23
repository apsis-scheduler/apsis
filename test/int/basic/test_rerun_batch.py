"""
Tests rerunning a run and its downstream instances as one rerun batch.
"""

import os
from ora import Time
from pathlib import Path
import pytest
import subprocess

from apsis.cmdline import format_time
from apsis.jobs import Job, Retry, dump_job
from apsis.service.client import APIError
from procstar_instance import ApsisService
from test_downstream import DATE, _dry_run, _job, _schedule, _service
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


def _held_service(tmp_path: Path, cfg: dict | None = None) -> tuple[ApsisService, Path]:
    """Returns a service and go file, with jobs left and right depending on source."""
    # succeeds the first time and then runs until the go file exists, giving up after a minute
    marker, go = tmp_path / "marker", tmp_path / "go"
    program = _shell(
        f"if ! test -e {marker}; then touch {marker}; exit 0; fi; "
        f"for i in $(seq 600); do test -e {go} && exit 0; sleep 0.1; done; exit 1"
    )
    jobs = [
        _job("source", program=program),
        _job("left", "source", rerun="always"),
        _job("right", "source", rerun="always"),
    ]
    return _service(jobs, cfg), go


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
    # fails the first time and then runs until the go file exists, giving up after a minute
    marker, go = tmp_path / "marker", tmp_path / "go"
    program = _shell(
        f"if ! test -e {marker}; then touch {marker}; exit 1; fi; "
        f"for i in $(seq 600); do test -e {go} && exit 0; sleep 0.1; done; exit 1"
    )
    jobs = [
        _job("fetch", program=program),
        _job("load", "fetch"),
        _job("report", "load"),
        _job("extra", "fetch"),
    ]
    svc = _service(jobs, {"waiting": {"max_time": 1}})
    with svc, svc.agent():
        fetch, load, report, extra = (_schedule(svc, j.job_id) for j in jobs)
        for run_id in (fetch, load, report, extra):
            svc.wait_run(run_id)
        # the new runs mustn't time out on a slow host
        del svc.cfg["waiting"]
        svc.write_cfg()
        svc.restart()

        # extra failed too but isn't named
        include = [{"job_id": j, "args": ARGS} for j in ("load", "report")]
        res = svc.client.rerun_batch(fetch, "not-succeeded", include=include)

        run_ids = res["rerun_batch"]["run_ids"]
        new_fetch, new_load, new_report = run_ids
        batch_id = f"b{new_fetch[1:]}"
        assert res["rerun_batch"] == {"id": batch_id, "run_ids": run_ids, "changed": []}
        assert res["show_run_id"] == new_fetch
        assert list(res["runs"]) == [new_fetch]
        assert svc.get_run(new_load)["state"] == "waiting"
        go.touch()

        runs = {r: svc.wait_run(r) for r in run_ids}
        assert [r["state"] for r in runs.values()] == ["success"] * 3
        for up, down in ((new_fetch, new_load), (new_load, new_report)):
            assert Time(runs[down]["times"]["running"]) >= Time(runs[up]["times"]["success"])
        assert list(svc.client.get_job_runs("extra")) == [extra]

        assert _conds(runs[new_load]) == [_pinned("fetch", new_fetch)]
        assert runs[new_load]["meta"]["rerun_batch"] == {"id": batch_id}
        header = runs[new_fetch]["meta"]["rerun_batch"]
        assert header["run_ids"] == run_ids
        log = _log_messages(svc, new_load)
        assert f"scheduled as rerun of {load}" in log
        assert f"in rerun batch {batch_id}, waits on {new_fetch}" in log
        assert f"waiting until: dependency fetch(date={DATE}) run {new_fetch} is success" in log

        # pinned runs are still dependents in the tree
        tree = svc.client.get_run_downstream(new_fetch)
        assert new_load in tree["instances"][1]["run_ids"]

        svc.restart()
        assert svc.get_run(new_fetch)["meta"]["rerun_batch"] == header


def test_pinned_states(tmp_path: Path) -> None:
    # succeeds the first time and fails after a while once the marker exists
    marker = tmp_path / "marker"
    program = _shell(f"if test -e {marker}; then sleep 1; exit 1; else touch {marker}; fi")
    jobs = [
        _job("source", program=program),
        _job("strict", "source", rerun="always"),
        _job("tolerant", conds=[_dep("source", "success", "failure")], rerun="always"),
    ]
    svc = _service(jobs)
    with svc, svc.agent():
        source, strict, tolerant = (_schedule(svc, j.job_id) for j in jobs)
        for run_id in (source, strict, tolerant):
            assert svc.wait_run(run_id)["state"] == "success"

        batch = svc.client.rerun_batch(source, "always")["rerun_batch"]

        new_source, new_strict, new_tolerant = batch["run_ids"]
        run = svc.wait_run(new_tolerant)
        assert run["state"] == "success"
        # accepted states survive being stored and read back
        assert run["conds"][0]["states"] == ["success", "failure"]
        assert svc.get_run(new_source)["state"] == "failure"
        # an old success of source doesn't count
        run = svc.wait_run(new_strict)
        assert run["state"] == "skipped"
        assert _conds(run) == [_pinned("source", new_source)]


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

        batch = svc.client.rerun_batch(fetch, "not-succeeded")["rerun_batch"]

        new_fetch, new_load, new_report = batch["run_ids"]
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

        batch = svc.client.rerun_batch(source, "always")["rerun_batch"]

        new_source, new_strict, new_tolerant = batch["run_ids"]
        strict_run = svc.wait_run(new_strict)
        tolerant_run = svc.wait_run(new_tolerant)
        retry_id = svc.get_run(new_source)["meta"]["retry"]["next"]
        last = svc.get_run(retry_id)
        assert last["state"] == "failure"
        assert strict_run["state"] == "skipped"
        assert strict_run["meta"]["state_reason"].startswith(f"upstream run {retry_id} of source(")
        assert Time(strict_run["times"]["skipped"]) >= Time(last["times"]["failure"])
        assert tolerant_run["state"] == "success"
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
        batch = svc.client.rerun_batch(old_source, "always")["rerun_batch"]
        new_source, new_child = batch["run_ids"]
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

        batch = svc.client.rerun_batch(source, "always")["rerun_batch"]

        new_source, new_child, new_leaf = batch["run_ids"]
        leaf_run = svc.wait_run(new_leaf)
        assert leaf_run["state"] == "success"
        source_retry, child_retry = (
            svc.get_run(r)["meta"]["retry"]["next"] for r in (new_source, new_child)
        )
        run = svc.get_run(child_retry)
        assert run["state"] == "success"
        assert Time(leaf_run["times"]["running"]) >= Time(run["times"]["success"])
        assert _conds(run) == [_pinned("source", new_source)]
        for run_id in (source_retry, child_retry):
            assert svc.get_run(run_id)["meta"]["rerun_batch"] == {"id": batch["id"]}
        header = svc.get_run(new_source)["meta"]["rerun_batch"]
        assert header["run_ids"] == [*batch["run_ids"], source_retry, child_retry]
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
        assert [r["rerun_batch"] for r in read["runs"][1:]] == [{"id": batch["id"]}] * 4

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

        batch = svc.client.rerun_batch(source, "always")["rerun_batch"]

        runs = [svc.wait_run(r) for r in batch["run_ids"]]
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


def test_cycle() -> None:
    jobs = [
        _job("source"),
        # depend on each other
        _job("ping", "source", "pong", rerun="always"),
        _job("pong", "ping", rerun="always"),
        _job("under", "pong", rerun="always"),
        _job("beside", "source", rerun="always"),
    ]
    with _service(jobs) as svc:
        source = _schedule(svc, "source")
        svc.wait_run(_schedule(svc, "beside"))
        old = {j: _schedule(svc, j) for j in ("ping", "pong", "under")}
        for run_id in old.values():
            svc.client.skip(run_id)

        tree = svc.client.get_run_downstream(source)
        for choice, beside in (("not-succeeded", "succeeded"), ("always", None)):
            reasons = {n["job_id"]: n["choices"][choice]["reason"] for n in tree["instances"]}
            assert reasons == {"beside": beside} | dict.fromkeys(old, "cycle")

        batch = svc.client.rerun_batch(source, "always")["rerun_batch"]

        runs = [svc.wait_run(r) for r in batch["run_ids"]]
        assert [r["job_id"] for r in runs] == ["source", "beside"]
        assert [r["state"] for r in runs] == ["success"] * 2
        for job_id, run_id in old.items():
            assert list(svc.client.get_job_runs(job_id)) == [run_id]
        lines = _dry_run(svc, source, "always")
        assert sum("left out, in a dependency cycle" in l for l in lines) == 3


def test_user_in_logs() -> None:
    jobs = [_job("source"), _job("child", "source", rerun="always")]
    svc = _service(jobs, {"proxy_auth": {"enabled": True}})
    svc.user = "alice"
    with svc, svc.http_client() as client:
        old = []
        for job in jobs:
            res = client.post("/api/v1/runs", json={"job_id": job.job_id, "args": ARGS})
            old += res.json()["runs"]
            svc.wait_run(old[-1])

        body = {"downstream": "always"}
        res = client.post(f"/api/v1/runs/{old[0]}/rerun", json=body).json()

        for run_id, new_id in zip(old, res["rerun_batch"]["run_ids"], strict=True):
            assert f"scheduled as rerun of {run_id} by alice" in run_log(client, new_id)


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
        batch = svc.client.rerun_batch(source, "always")["rerun_batch"]
        new_source, new_dropped, new_kept = batch["run_ids"]

        dump_job(svc.jobs_dir, _job("kept", "source", conds=[always], rerun="always"))
        dump_job(svc.jobs_dir, _job("dropped", rerun="always"))
        svc.client.reload_jobs()

        # without the dependency nothing is left to wait for
        assert svc.wait_run(new_dropped)["state"] == "success"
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
            for content in (b'["downstream"]', b'"always"', b"{"):
                res = client.post(url, content=content)
                assert res.status_code == 400
                assert res.json() == {"error": "request body must be a JSON object"}

            for body, message in (
                ({"downstream": "all"}, "unknown downstream choice: all"),
                ({"downstream": "always", "include": [{"job_id": "child"}]}, "include must be"),
                ({"downstream": "always", "include": None}, "include must be"),
                ({"downstream": "always", "rerun_root": "no"}, "rerun_root must be a boolean"),
                ({"downstream": "always", "exclude": []}, "unexpected keys: exclude"),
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
        (new_source,) = batch["run_ids"]
        assert svc.wait_run(new_source)["job_id"] == "source"
        assert list(svc.client.get_job_runs("child")) == [child]

        roots = set(svc.client.get_job_runs("source"))
        batch = svc.client.rerun_batch(source, "not-succeeded", rerun_root=False)["rerun_batch"]

        (new_child,) = batch["run_ids"]
        run = svc.wait_run(new_child)
        assert run["state"] == "success"
        assert _conds(run) == [_plain("source")]
        assert set(svc.client.get_job_runs("source")) == roots


def test_everything() -> None:
    jobs = [_job("source"), _job("done", "source"), _job("kept", "source", rerun="never")]
    with _service(jobs) as svc:
        source, done, kept = (_schedule(svc, j.job_id) for j in jobs)
        svc.wait_run(done)
        svc.wait_run(kept)

        batch = svc.client.rerun_batch(source, "everything")["rerun_batch"]

        runs = [svc.wait_run(r) for r in batch["run_ids"]]
        assert [r["job_id"] for r in runs] == ["source", "done"]
        assert svc.client.get_rerun_batch(batch["id"])["choice"] == "everything"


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
        batch = svc.client.rerun_batch(source, "everything")["rerun_batch"]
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
        rerun = ("rerun", source, "--downstream", "always")

        code, lines = _answer(svc, b"n\n", *rerun)
        assert code == 1
        assert lines[-1].startswith("rerun the run and 1 downstream instances?")
        assert list(svc.client.get_job_runs("child")) == [child]

        capfd.readouterr()
        code, lines = _answer(svc, b"n\n", *rerun, "--format", "json")
        # stdout is left for the formatted output
        assert (code, lines) == (1, [])
        assert "rerun the run and 1 downstream instances?" in capfd.readouterr().err

        code, lines = _answer(svc, b"y\n", *rerun)
        assert code == 0
        (new_child,) = set(svc.client.get_job_runs("child")) - {child}
        (new_source,) = set(svc.client.get_job_runs("source")) - {source}
        assert lines[-1].endswith(f"rerun batch b{new_source[1:]}: {new_source} {new_child}")
        svc.wait_run(new_child)

        sources = set(svc.client.get_job_runs("source"))
        batch = svc.run_apsis_json(*rerun, "--downstream-only", "--yes")
        (newest,) = batch["run_ids"]
        assert batch == {"id": f"b{newest[1:]}", "run_ids": [newest], "changed": []}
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
        res = client.post(f"/api/v1/runs/{source}/rerun", json={"downstream": "always"}).json()
        batch_id, run_ids = res["rerun_batch"]["id"], res["rerun_batch"]["run_ids"]
        new_source, left, right = run_ids
        _wait_running(svc, new_source)
        url = f"/api/v1/rerun_batches/{batch_id}"

        read = client.get(url).json()

        header = svc.get_run(new_source)["meta"]["rerun_batch"]
        assert {k: v for k, v in read.items() if k != "runs"} == {
            "id": batch_id,
            "user": "alice",
            "time": header["time"],
            "run_id": source,
            "choice": "always",
            "counts": {"running": 1, "waiting": 2},
        }
        assert [(r["run_id"], r["job_id"], r["args"], r["state"]) for r in read["runs"]] == [
            (new_source, "source", ARGS, "running"),
            (left, "left", ARGS, "waiting"),
            (right, "right", ARGS, "waiting"),
        ]
        assert [r["pinned"] for r in read["runs"]] == [[], [new_source], [new_source]]
        svc.restart()
        assert client.get(url).json() == read

        res = client.post(f"{url}/cancel")

        assert res.json() == {"run_ids": [right, left]}
        assert [svc.get_run(r)["state"] for r in run_ids] == ["running", "skipped", "skipped"]
        for run_id in (left, right):
            assert f"cancelled rerun batch {batch_id} by alice" in run_log(client, run_id)
        assert client.post(f"{url}/cancel").json() == {"run_ids": []}

        # not a number, no such run, a later run of the batch, and a run outside any batch
        for unknown in ("x", new_source, "b999", f"b{left[1:]}", f"b{source[1:]}"):
            path = f"/api/v1/rerun_batches/{unknown}"
            for res in (client.get(path), client.post(f"{path}/cancel")):
                assert res.status_code == 404
                assert res.json() == {"error": f"unknown rerun batch {unknown}"}

        go.touch()
        assert svc.wait_run(new_source)["state"] == "success"


def test_cli_batch(tmp_path: Path) -> None:
    svc, go = _held_service(tmp_path)
    with svc, svc.agent():
        source, left, right = (_schedule(svc, j) for j in ("source", "left", "right"))
        for run_id in (source, left, right):
            svc.wait_run(run_id)
        batch = svc.client.rerun_batch(source, "always")["rerun_batch"]
        new_source, new_left, new_right = batch["run_ids"]
        _wait_running(svc, new_source)
        time = format_time(svc.client.get_rerun_batch(batch["id"])["time"])
        command = ("batch", batch["id"])
        shown = [
            f"rerun batch {batch['id']}: always rerun of {source} at {time}",
            "1 running, 2 waiting",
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
        assert (code, lines) == (0, [*shown, f"{question}skipped {new_right} {new_left}"])

        code, out = svc.run_apsis_cmd(*command, "--cancel", "--yes")
        assert code == 0
        assert out.decode().splitlines()[-1] == "no runs to skip"

        code, out = svc.run_apsis_cmd("batch", "b999")
        assert code == 1
        assert "unknown rerun batch b999" in out.decode()

        go.touch()
        assert svc.wait_run(new_source)["state"] == "success"
