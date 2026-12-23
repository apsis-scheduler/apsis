"""
Tests rerunning a run and its downstream instances as one rerun batch.
"""

import os
from ora import Time
from pathlib import Path
import pytest

from apsis.jobs import dump_job
from apsis.service.client import APIError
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
        run = svc.get_run(new_strict)
        assert run["state"] == "waiting"
        assert _conds(run) == [_pinned("source", new_source)]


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


def test_cli(capfd: pytest.CaptureFixture[str]) -> None:
    jobs = [_job("source"), _job("child", "source", rerun="always")]
    with _service(jobs) as svc:
        source = _schedule(svc, "source")
        child = _schedule(svc, "child")
        svc.wait_run(child)
        rerun = ("rerun", source, "--downstream", "always")

        def answer(reply: bytes, *flags: str) -> tuple[int, list[str]]:
            """Runs the rerun on a terminal and types `reply` at its question."""
            terminal, stdin = os.openpty()
            try:
                os.write(terminal, reply)
                code, out = svc.run_apsis_cmd(*rerun, *flags, stdin=stdin)
            finally:
                os.close(terminal)
                os.close(stdin)
            return code, out.decode().splitlines()

        code, lines = answer(b"n\n")
        assert code == 1
        assert lines[-1].startswith("rerun the run and 1 downstream instances?")
        assert list(svc.client.get_job_runs("child")) == [child]

        capfd.readouterr()
        code, lines = answer(b"n\n", "--format", "json")
        # stdout is left for the formatted output
        assert (code, lines) == (1, [])
        assert "rerun the run and 1 downstream instances?" in capfd.readouterr().err

        code, lines = answer(b"y\n")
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
