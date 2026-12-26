from collections.abc import Iterable

import pytest

from procstar_instance import ApsisService
from apsis.jobs import Job, dump_job, jso_to_job
from apsis.service.client import APIError

# -------------------------------------------------------------------------------

DATE = "2026-01-01"


def _job(
    job_id: str,
    *deps: str,
    params: Iterable[str] = ("date",),
    program: dict | None = None,
    conds: Iterable[dict] = (),
    rerun: str | None = None,
) -> Job:
    jso = {
        "params": list(params),
        "program": program or {"type": "no-op"},
        "condition": [{"type": "dependency", "job_id": d} for d in deps] + list(conds),
    }
    if rerun is not None:
        jso["rerun"] = rerun
    return jso_to_job(jso, job_id)


def _service(jobs: list[Job], cfg: dict | None = None) -> ApsisService:
    svc = ApsisService(cfg=cfg or {})
    for job in jobs:
        dump_job(svc.jobs_dir, job)
    return svc


def _schedule(svc: ApsisService, job_id: str, **args: str) -> str:
    return svc.client.schedule(job_id, {"date": DATE} | args)["run_id"]


def _dry_run(svc: ApsisService, run_id: str, choice: str) -> list[str]:
    """Returns the lines `apsis rerun --downstream --dry-run` prints."""
    code, out = svc.run_apsis_cmd("rerun", run_id, "--downstream", choice, "--dry-run")
    assert code == 0
    return out.decode().splitlines()


def test_failed_chain():
    program = {"type": "procstar-shell", "command": "exit 1", "group_id": "default"}
    jobs = [_job("fetch", program=program), _job("load", "fetch"), _job("report", "load")]
    svc = _service(jobs, {"waiting": {"max_time": 1}})
    with svc, svc.agent():
        report = _schedule(svc, "report")
        load = _schedule(svc, "load")
        fetch = _schedule(svc, "fetch")
        for run_id in (fetch, load, report):
            svc.wait_run(run_id)

        tree = svc.client.get_run_downstream(fetch)
        args = {"date": DATE}
        reason = f"waiting for dependency fetch(date={DATE}) is success: timeout after 1.0 s"
        included = {"included": True, "reason": None, "parent": None}
        assert tree["root"] | {"state_reason": None} == {
            "job_id": "fetch",
            "args": args,
            "run_ids": [fetch],
            "run_id": fetch,
            "state": "failure",
            "state_reason": None,
            "rerun": "not-succeeded",
            "parents": [],
            "waits_on": [],
        }
        assert tree["instances"][0] == {
            "job_id": "load",
            "args": args,
            "run_ids": [load],
            "run_id": load,
            "state": "error",
            "state_reason": reason,
            "rerun": "not-succeeded",
            "parents": [{"job_id": "fetch", "args": args}],
            "waits_on": [],
            "choices": {"not-succeeded": included, "always": included, "everything": included},
        }
        assert [n["job_id"] for n in tree["instances"]] == ["load", "report"]
        assert tree["counts"] == {"not-succeeded": 2, "always": 2, "everything": 2}

        lines = _dry_run(svc, fetch, "not-succeeded")
        report_reason = f"waiting for dependency load(date={DATE}) is success: timeout after 1.0 s"
        root_reason = tree["root"]["state_reason"]
        root_reason = "" if root_reason is None else f": {root_reason}"
        assert lines == [
            f"[X] {fetch} fetch(date={DATE}) failure{root_reason}",
            f"  [!] {load} load(date={DATE}) error: {reason}",
            f"    [!] {report} report(date={DATE}) error: {report_reason}",
            "2 of 2 downstream instances would be rerun with not-succeeded, 2 with always,"
            " 2 with everything",
        ]
        assert svc.run_apsis_json("rerun", fetch, "--downstream", "always", "--dry-run") == tree
        # a dry run creates no runs
        assert list(svc.client.get_job_runs("load")) == [load]

        with pytest.raises(APIError) as exc:
            svc.client.get_run_downstream("r999")
        assert exc.value.status == 404
