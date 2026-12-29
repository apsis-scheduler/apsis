from typing import TYPE_CHECKING

from apsis.lib.api import job_to_jso, run_to_summary_jso

if TYPE_CHECKING:
    from apsis.jobs import Job, Jobs

# -------------------------------------------------------------------------------


def make_agent_conn(conn):
    return {
        "type": "agent_conn",
        "conn": conn.to_jso(),
    }


def make_agent_conn_delete(conn_id):
    return {
        "type": "agent_conn_delete",
        "conn_id": conn_id,
    }


def make_job(job: "Job", jobs: "Jobs | None" = None, *, cfg: dict) -> dict:
    return {
        "type": "job",
        "job": job_to_jso(job, jobs=jobs, cfg=cfg),
    }


def make_job_add(job: "Job", jobs: "Jobs | None" = None, *, cfg: dict) -> dict:
    return {
        "type": "job_add",
        "job": job_to_jso(job, jobs=jobs, cfg=cfg),
    }


def make_job_delete(job_id):
    return {
        "type": "job_delete",
        "job_id": job_id,
    }


def make_run_delete(run):
    return {
        "type": "run_delete",
        "run_id": run.run_id,
        "job_id": run.inst.job_id,
    }


def make_run_summary(run):
    return {
        "type": "run_summary",
        "run_summary": run_to_summary_jso(run),
    }


def make_run_transition(run):
    return {
        "type": "run_transition",
        "run_summary": run_to_summary_jso(run),
    }
