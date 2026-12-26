import asyncio
from pathlib import Path
import time

import ujson
from websockets.sync.client import ClientConnection

from procstar_instance import ApsisService
from apsis.jobs import Job, dump_job, jso_to_job

JOB_DIR = Path(__file__).parent / "jobs"

# -------------------------------------------------------------------------------


def test_rerun():
    with ApsisService(job_dir=JOB_DIR) as inst, inst.agent():
        run_id = inst.client.schedule("print time", {"color": "green", "exit": "4"})["run_id"]
        res = inst.wait_run(run_id)
        assert res["state"] == "failure"
        assert res["meta"]["program"]["status"]["exit_code"] == 4
        output = inst.client.get_output(run_id, "output")

        # Wait to ensure the date output differs
        time.sleep(1)

        run_id = inst.client.rerun(run_id)["run_id"]
        res = inst.wait_run(run_id)
        assert res["args"] == {"color": "green", "exit": "4"}
        assert res["state"] == "failure"
        assert res["meta"]["program"]["status"]["exit_code"] == 4
        new_output = inst.client.get_output(run_id, "output")
        assert new_output.startswith(b"color=green")
        assert new_output != output


def test_cli_rerun_several():
    svc = ApsisService()
    dump_job(svc.jobs_dir, _job("job"))
    with svc:
        run_ids = [svc.client.schedule("job", {})["run_id"] for _ in range(2)]
        for run_id in run_ids:
            svc.wait_run(run_id)

        code, out = svc.run_apsis_cmd("rerun", *run_ids)

        assert code == 0
        new_ids = set(svc.client.get_job_runs("job")) - set(run_ids)
        assert len(new_ids) == 2
        assert all(f"run {r} job()" in out.decode() for r in new_ids)


def _job(job_id: str, **settings: str) -> Job:
    return jso_to_job({"program": {"type": "no-op"}, **settings}, job_id)


def _recv_job_reruns(ws: ClientConnection, count: int) -> dict[str, str]:
    """Receives `count` job messages and returns the rerun value of each job."""
    reruns = {}
    while len(reruns) < count:
        msgs = ujson.loads(ws.recv(timeout=10))
        reruns |= {m["job"]["job_id"]: m["job"]["rerun"] for m in msgs if "job" in m}
    return reruns


def test_job_rerun_setting():
    svc = ApsisService(cfg={"rerun": {"job_default": "never"}})
    dump_job(svc.jobs_dir, _job("set", rerun="not-succeeded"))
    dump_job(svc.jobs_dir, _job("unset"))
    expected = {"set": "not-succeeded", "unset": "never"}
    with svc:
        assert {j: svc.client.get_job(j)["rerun"] for j in expected} == expected
        assert {j["job_id"]: j["rerun"] for j in svc.client.get_jobs()} == expected

        msgs = asyncio.run(svc.read_summary("init&types=job"))
        assert {m["job"]["job_id"]: m["job"]["rerun"] for m in msgs if "job" in m} == expected

        with svc.connect_ws("/api/v1/summary?init") as ws:
            assert _recv_job_reruns(ws, 2) == expected

            # a reload sends changed and added jobs
            dump_job(svc.jobs_dir, _job("set"))
            dump_job(svc.jobs_dir, _job("new"))
            svc.client.reload_jobs()
            assert _recv_job_reruns(ws, 2) == {"set": "never", "new": "never"}
