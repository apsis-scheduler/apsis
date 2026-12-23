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


def _choices(tree: dict, choice: str) -> dict[str, tuple[str | None, str | None]]:
    """Returns the left out reason and named parent of each instance, by job ID."""
    result = {}
    for node in tree["instances"]:
        c = node["choices"][choice]
        assert c["included"] == (c["reason"] is None)
        result[node["job_id"]] = c["reason"], c["parent"] and c["parent"]["job_id"]
    return result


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
            "state": "failure",
            "state_reason": None,
            "rerun": "not-succeeded",
            "depth": 0,
            "parents": [],
        }
        assert tree["instances"][0] == {
            "job_id": "load",
            "args": args,
            "run_ids": [load],
            "state": "error",
            "state_reason": reason,
            "rerun": "not-succeeded",
            "depth": 1,
            "parents": [{"job_id": "fetch", "args": args}],
            "choices": {"not-succeeded": included, "always": included, "everything": included},
        }
        assert [(n["job_id"], n["depth"]) for n in tree["instances"]] == [
            ("load", 1),
            ("report", 2),
        ]
        assert tree["counts"] == {"not-succeeded": 2, "always": 2, "everything": 2}
        assert tree["truncated"] is False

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


def test_succeeded_and_never():
    jobs = [
        _job("source"),
        _job("safe", "source", rerun="always"),
        _job("after_safe", "safe", rerun="always"),
        _job("plain", "source"),
        _job("after_plain", "plain", rerun="always"),
        _job("never", "source", rerun="never"),
        _job("after_never", "never", rerun="always"),
    ]
    with _service(jobs) as svc:
        source = _schedule(svc, "source")
        runs = {j.job_id: _schedule(svc, j.job_id) for j in jobs[1:]}
        for run_id in runs.values():
            svc.wait_run(run_id)

        tree = svc.client.get_run_downstream(source)
        assert _choices(tree, "always") == {
            "safe": (None, None),
            "after_safe": (None, None),
            "plain": ("succeeded", None),
            "after_plain": ("needs-parent", "plain"),
            "never": ("never", None),
            "after_never": ("needs-parent", "never"),
        }
        assert _choices(tree, "everything") == {
            "safe": (None, None),
            "after_safe": (None, None),
            "plain": (None, None),
            "after_plain": (None, None),
            "never": ("never", None),
            "after_never": ("needs-parent", "never"),
        }
        assert tree["counts"] == {"not-succeeded": 0, "always": 2, "everything": 4}

        svc.client.mark(runs["never"], "failure")
        svc.client.mark(runs["after_never"], "error")
        tree = svc.client.get_run_downstream(source)
        choices = _choices(tree, "not-succeeded")
        assert choices["never"] == ("never", None)
        assert choices["after_never"] == ("needs-parent", "never")

        lines = _dry_run(svc, source, "not-succeeded")
        assert any(
            l.startswith(f"  [X] {runs['never']} never(date={DATE}) failure")
            and l.endswith("left out, rerun: never")
            for l in lines
        )
        assert any(
            l.startswith(f"    [!] {runs['after_never']} after_never(date={DATE}) error")
            and l.endswith(f"left out, needs never(date={DATE}), which isn't being rerun")
            for l in lines
        )
        assert lines[-1] == (
            "0 of 6 downstream instances would be rerun with not-succeeded, 2 with always,"
            " 4 with everything"
        )


def test_in_flight():
    never_ready = {"type": "const", "value": False}
    jobs = [_job("source"), _job("busy", "source", conds=[never_ready]), _job("under", "busy")]
    with _service(jobs) as svc:
        source = _schedule(svc, "source")
        _schedule(svc, "busy")
        under = _schedule(svc, "under")
        svc.client.skip(under)
        svc.client.mark(under, "failure")

        tree = svc.client.get_run_downstream(source)

        assert _choices(tree, "not-succeeded") == {
            "busy": ("in-flight", None),
            "under": (None, None),
        }


def test_graph():
    jobs = [
        _job("source"),
        _job("shard", "source", params=["date", "color"]),
        _job("left", "source"),
        _job("right", "left"),
        _job("join", "source", "right"),
        # depend on each other
        _job("ping", "source", "pong"),
        _job("pong", "ping"),
    ]
    with _service(jobs) as svc:
        source = _schedule(svc, "source")
        for color in ("red", "blue"):
            _schedule(svc, "shard", color=color)
        for job_id in ("left", "right", "join"):
            _schedule(svc, job_id)
        for job_id in ("ping", "pong"):
            svc.client.skip(_schedule(svc, job_id))

        tree = svc.client.get_run_downstream(source)

        assert [
            (
                n["job_id"],
                n["args"].get("color"),
                n["depth"],
                [p["job_id"] for p in n["parents"]],
            )
            for n in tree["instances"]
        ] == [
            ("join", None, 1, ["source", "right"]),
            ("left", None, 1, ["source"]),
            ("ping", None, 1, ["source", "pong"]),
            ("shard", "blue", 1, ["source"]),
            ("shard", "red", 1, ["source"]),
            ("right", None, 2, ["left"]),
            ("pong", None, 2, ["ping"]),
        ]
        lines = _dry_run(svc, source, "not-succeeded")
        assert any(
            " join(" in l and l.endswith(f"also depends on right(date={DATE})") for l in lines
        )


def test_cut_short():
    jobs = [_job("source"), _job("a", "source"), _job("b", "source")]
    with _service(jobs, {"rerun": {"downstream": {"max_runs": 1}}}) as svc:
        source = _schedule(svc, "source")
        _schedule(svc, "a")
        _schedule(svc, "b")

        tree = svc.client.get_run_downstream(source)

        assert [n["job_id"] for n in tree["instances"]] == ["a"]
        assert tree["truncated"] is True
        lines = _dry_run(svc, source, "always")
        assert lines[-1] == "the tree is cut short at 1 downstream instances"
