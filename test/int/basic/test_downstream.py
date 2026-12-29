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
    program: dict | None = None,
    conds: Iterable[dict] = (),
    rerun: str | None = None,
) -> Job:
    jso = {
        "params": ["date"],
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


def _schedule(svc: ApsisService, job_id: str) -> str:
    return svc.client.schedule(job_id, {"date": DATE})["run_id"]


def test_downstream_route() -> None:
    with _service([_job("fetch"), _job("load", "fetch")]) as svc:
        fetch = _schedule(svc, "fetch")
        load = _schedule(svc, "load")
        svc.wait_run(load)

        tree = svc.client.get_run_downstream(fetch)

        assert tree["root"]["run_id"] == fetch
        assert [n["run_id"] for n in tree["instances"]] == [load]
        with pytest.raises(APIError) as exc:
            svc.client.get_run_downstream("r999")
        assert exc.value.status == 404
