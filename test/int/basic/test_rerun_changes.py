"""
Tests rerunning a run on a different env.
"""

from collections.abc import Iterator
from contextlib import contextmanager
import json
from pathlib import Path

import httpx
import pytest

from apsis.jobs import Job, Retry, dump_job
from apsis.runs import join_args
from procstar_instance import ApsisService
from test_downstream import DATE, _job, _service
from test_unix_socket import run_log

# -------------------------------------------------------------------------------

PROXY_AUTH = {"proxy_auth": {"enabled": True}}
LATER = "2100-01-01T00:00:00Z"


def _template(tmp_path: Path) -> str:
    return f"{tmp_path}/envs/{{env}}/bin/run"


def _word(tmp_path: Path, env: str) -> str:
    return _template(tmp_path).replace("{env}", env)


def _make_envs(tmp_path: Path) -> None:
    """Makes envs that echo their name and args, where only broken fails."""
    for env, code in (("old", 0), ("new", 0), ("broken", 1)):
        path = Path(_word(tmp_path, env))
        path.parent.mkdir(parents=True)
        path.write_text(f'#!/bin/sh\necho {env} "$@"\nexit {code}\n')
        path.chmod(0o755)


def _argv(word: str, *args: str) -> dict:
    return {"type": "procstar", "argv": [word, *args], "group_id": "default"}


def _cfg(tmp_path: Path, pattern: str = "[a-z]+") -> dict:
    env = {"path": _template(tmp_path), "pattern": pattern}
    return PROXY_AUTH | {"rerun": {"changes": {"users": ["alice"], "env": env}}}


@contextmanager
def _alice(jobs: list[Job], cfg: dict) -> Iterator[tuple[ApsisService, httpx.Client]]:
    """Yields a service and a client of it for alice."""
    svc = _service(jobs, cfg)
    svc.user = "alice"
    with svc, svc.http_client() as client:
        yield svc, client


def _new_run_id(res: httpx.Response) -> str:
    assert res.status_code == 200, res.text
    (run_id,) = res.json()["runs"]
    return run_id


def _schedule(client: httpx.Client, job_id: str, time: str = "now") -> str:
    body = {"job_id": job_id, "args": {"date": DATE}, "times": {"schedule": time}}
    return _new_run_id(client.post("/api/v1/runs", json=body))


def _rerun(client: httpx.Client, run_id: str, env: str) -> str:
    body = {"changes": {"env": env}}
    return _new_run_id(client.post(f"/api/v1/runs/{run_id}/rerun", json=body))


def _output(client: httpx.Client, run_id: str) -> str:
    return client.get(f"/api/v1/runs/{run_id}/output/output").text


def test_rerun_env(tmp_path: Path) -> None:
    _make_envs(tmp_path)
    jobs = [_job("build", program=_argv(_word(tmp_path, "old"), "{{ date }}", "x y"))]
    with _alice(jobs, _cfg(tmp_path)) as (svc, client), svc.agent():
        old = _schedule(client, "build")
        svc.wait_run(old)
        res = client.get(f"/api/v1/runs/{old}/rerun_changes")
        assert res.json() == {"env": {"current": "old", "pattern": "[a-z]+"}}

        res = client.post(f"/api/v1/runs/{old}/rerun", json={"changes": {"env": "new"}})
        new = _new_run_id(res)

        assert res.json()["show_run_id"] == new
        run = svc.wait_run(new)
        assert run["state"] == "success"
        assert _output(client, new) == f"new {DATE} x y\n"
        word = _word(tmp_path, "new")
        program = svc.get_run(old)["program"]
        argv = [word, DATE, "x y"]
        assert run["program"] == program | {"argv": argv, "str": join_args(argv)}
        old_word = _word(tmp_path, "old")
        env = {"from": "old", "to": "new", "from_path": old_word, "path": word}
        assert run["meta"]["rerun_changes"] == {"user": "alice", "env": env}
        assert f"scheduled as rerun of {old} with env new instead of old by alice" in run_log(
            client, new
        )

        # a plain rerun goes back to the job's command
        plain = _new_run_id(client.post(f"/api/v1/runs/{new}/rerun"))
        run = svc.wait_run(plain)
        assert run["program"] == program
        assert "rerun_changes" not in run["meta"]


def test_retry_keeps_env(tmp_path: Path) -> None:
    _make_envs(tmp_path)
    job = _job("build", program=_argv(_word(tmp_path, "old")))
    job.retry = Retry(1, 1)
    with _alice([job], _cfg(tmp_path)) as (svc, client), svc.agent():
        old = _schedule(client, "build")
        svc.wait_run(old)

        new = _rerun(client, old, "broken")

        run = svc.wait_run(new)
        retry_id = run["meta"]["retry"]["next"]
        retry = svc.wait_run(retry_id)
        assert retry["state"] == "failure"
        assert _output(client, retry_id) == "broken\n"
        assert retry["meta"]["rerun_changes"] == run["meta"]["rerun_changes"]


def test_downstream_keeps_command(tmp_path: Path) -> None:
    _make_envs(tmp_path)
    word = _word(tmp_path, "old")
    jobs = [
        _job("build", program=_argv(word)),
        _job("child", "build", program=_argv(word), rerun="always"),
    ]
    with _alice(jobs, _cfg(tmp_path)) as (svc, client), svc.agent():
        old, child = _schedule(client, "build"), _schedule(client, "child")
        svc.wait_run(old)
        svc.wait_run(child)

        body = {"changes": {"env": "new"}, "downstream": "always"}
        res = client.post(f"/api/v1/runs/{old}/rerun", json=body)

        assert res.status_code == 200, res.text
        new, new_child = res.json()["rerun_batch"]["run_ids"]
        assert svc.wait_run(new)["state"] == "success"
        assert _output(client, new) == "new\n"
        run = svc.wait_run(new_child)
        assert _output(client, new_child) == "old\n"
        assert "rerun_changes" not in run["meta"]


def test_env_kept_through_reload_and_restart(tmp_path: Path) -> None:
    _make_envs(tmp_path)

    def job(arg: str) -> Job:
        program = _argv(_word(tmp_path, "old"), arg)
        return _job("build", program=program, conds=[{"type": "const", "value": False}])

    with _alice([job("a")], _cfg(tmp_path)) as (svc, client), svc.agent():
        old = _schedule(client, "build")
        client.post(f"/api/v1/runs/{old}/skip")
        new = _rerun(client, old, "new")
        assert svc.get_run(new)["state"] == "waiting"

        dump_job(svc.jobs_dir, job("b"))
        assert client.post("/api/control/reload_jobs").status_code == 200
        run = svc.get_run(new)
        assert run["program"]["argv"] == [_word(tmp_path, "new"), "b"]

        svc.stop_serve()
        dump_job(svc.jobs_dir, job("c"))
        svc.start_serve()
        svc.wait_for_serve()
        run = svc.get_run(new)
        assert run["program"]["argv"] == [_word(tmp_path, "new"), "c"]
        assert run["meta"]["rerun_changes"]["env"]["to"] == "new"

        client.post(f"/api/v1/runs/{new}/start")
        assert svc.wait_run(new)["state"] == "success"
        assert _output(client, new) == "new c\n"


def test_rerun_after_job_moves_env(tmp_path: Path) -> None:
    _make_envs(tmp_path)
    old_word, new_word = _word(tmp_path, "old"), _word(tmp_path, "new")
    jobs = [_job("build", program=_argv(old_word))]
    with _alice(jobs, _cfg(tmp_path)) as (svc, client), svc.agent():
        old = _schedule(client, "build")
        svc.wait_run(old)
        dump_job(svc.jobs_dir, _job("build", program=_argv(new_word)))
        assert client.post("/api/control/reload_jobs").status_code == 200

        # the job's env is offered, not the one the run ran
        res = client.get(f"/api/v1/runs/{old}/rerun_changes")
        assert res.json()["env"]["current"] == "new"
        moved = _rerun(client, old, "new")

        run = svc.wait_run(moved)
        assert run["state"] == "success"
        env = {"from": "new", "to": "new", "from_path": new_word, "path": new_word}
        assert run["meta"]["rerun_changes"]["env"] == env

        again = _rerun(client, moved, "old")

        assert svc.wait_run(again)["state"] == "success"
        assert _output(client, again) == "old\n"


def test_job_gone(tmp_path: Path) -> None:
    jobs = [_job("build", program=_argv(_word(tmp_path, "old")))]
    with _alice(jobs, _cfg(tmp_path)) as (svc, client):
        run_id = _schedule(client, "build", LATER)
        client.post(f"/api/v1/runs/{run_id}/skip")
        (svc.jobs_dir / "build.yaml").unlink()
        assert client.post("/api/control/reload_jobs").status_code == 200
        url = f"/api/v1/runs/{run_id}"
        body = {"changes": {"env": "new"}}

        res = client.post(f"{url}/rerun", json=body)

        assert res.status_code == 400, res.text
        assert "can't bind the job" in res.json()["error"]
        assert client.get(f"{url}/rerun_changes").json() == {}
        # who may is checked before the job
        res = client.post(f"{url}/rerun", json=body, headers={"X-Remote-User": "bob"})
        assert res.status_code == 403


def test_schedule_ignores_record(tmp_path: Path) -> None:
    old_word = _word(tmp_path, "old")
    jobs = [_job("build", program=_argv(old_word))]
    with _alice(jobs, _cfg(tmp_path)) as (svc, client):
        env = {"from": "old", "to": "new", "from_path": old_word, "path": _word(tmp_path, "new")}
        record = {"user": "alice", "env": env}
        body = {
            "job_id": "build",
            "args": {"date": DATE},
            "times": {"schedule": LATER},
            "rerun_changes": record,
            "meta": {"rerun_changes": record},
        }

        run_id = _new_run_id(client.post("/api/v1/runs", json=body))

        run = svc.get_run(run_id)
        assert "rerun_changes" not in run["meta"]
        assert run["program"]["argv"] == [old_word]


def test_refused(tmp_path: Path) -> None:
    old_word = _word(tmp_path, "old")
    programs = {
        "build": _argv(old_word),
        "shell": {"type": "procstar-shell", "command": old_word, "group_id": "default"},
        "longer": _argv(old_word + ".sh"),
        "prefixed": _argv("/x" + old_word),
        "nested": _argv(_word(tmp_path, "a/b")),
        "noop": {"type": "no-op"},
    }
    jobs = [_job(j, program=dict(p)) for j, p in programs.items()]
    # loose enough to let path parts through
    pattern = "[a-z./]+"
    with _alice(jobs, _cfg(tmp_path, pattern)) as (svc, client):
        runs = {j: _schedule(client, j, LATER) for j in programs}

        def refused(body: dict, status: int, message: str, job_id: str = "build", **kw) -> None:
            url = f"/api/v1/runs/{runs[job_id]}/rerun"
            res = client.post(url, json=body, **kw)
            assert res.status_code == status, (job_id, body, res.text)
            assert message in res.json()["error"], (job_id, body)

        changes = {"changes": {"env": "new"}}
        for body in (changes, changes | {"downstream": "always"}):
            refused(body, 403, "not allowed", headers={"X-Remote-User": "bob"})
        # a prefix of new1 matches the pattern
        for name in ("New", "new1", "", 5):
            refused({"changes": {"env": name}}, 400, "doesn't match")
        for name in ("a/b", ".", ".."):
            refused({"changes": {"env": name}}, 400, "isn't a single path part")
        for value in (None, ["env"]):
            refused({"changes": value}, 400, "changes must be an object")
        refused({"changes": {}}, 400, "missing key: env")
        refused({"changes": {"env": "new", "argv": ["x"]}}, 400, "unexpected keys: argv")
        refused(changes | {"command": "x"}, 400, "unexpected keys: command")
        for body in (changes, changes | {"downstream": "always"}):
            refused(body | {"rerun_root": False}, 400, "unless rerun_root is true")
        for job_id in ("shell", "longer", "prefixed", "nested"):
            refused(changes, 400, "doesn't start with", job_id)
        refused(changes, 400, "has no command list", "noop")

        for job_id, run_id in runs.items():
            assert list(client.get(f"/api/v1/jobs/{job_id}/runs").json()["runs"]) == [run_id]
            if job_id != "build":
                assert client.get(f"/api/v1/runs/{run_id}/rerun_changes").json() == {}
        url = f"/api/v1/runs/{runs['build']}/rerun_changes"
        assert client.get(url).json() == {"env": {"current": "old", "pattern": pattern}}
        assert client.get(url, headers={"X-Remote-User": "bob"}).json() == {}
        assert client.get("/api/v1/runs/r999/rerun_changes").status_code == 404


def test_unprintable_env_name(tmp_path: Path) -> None:
    jobs = [_job("build", program=_argv(_word(tmp_path, "old")))]
    # loose enough to let anything but a slash through
    with _alice(jobs, _cfg(tmp_path, "[^/]+")) as (_, client):
        run_id = _schedule(client, "build", LATER)

        for name in ("a\nb", "a\x1bb", "a\x00b", "a\ud800b"):
            # httpx can't encode a lone surrogate, so send it escaped
            body = json.dumps({"changes": {"env": name}})
            res = client.post(f"/api/v1/runs/{run_id}/rerun", content=body)
            assert res.status_code == 400, (name, res.text)
            assert "isn't printable" in res.json()["error"], name

        assert list(client.get("/api/v1/jobs/build/runs").json()["runs"]) == [run_id]


def test_proxy_user_is_normalised(tmp_path: Path) -> None:
    jobs = [_job("build", program=_argv(_word(tmp_path, "old")))]
    cfg = _cfg(tmp_path)
    cfg["rerun"]["changes"]["users"] = ["alice", "Carol"]
    with _alice(jobs, cfg) as (svc, client):
        run_id = _schedule(client, "build", LATER)
        url = f"/api/v1/runs/{run_id}/rerun"
        body = {"changes": {"env": "new"}}

        res = client.post(url, json=body, headers={"X-Remote-User": "Alice@EXAMPLE.COM"})
        assert svc.get_run(_new_run_id(res))["meta"]["rerun_changes"]["user"] == "alice"

        # the user is lowercased, so an upper case name in users matches nobody
        for user in ("Carol", "carol"):
            res = client.post(url, json=body, headers={"X-Remote-User": user})
            assert res.status_code == 403, (user, res.text)


@pytest.mark.parametrize(
    "off, status, message",
    [
        # the header is ignored without proxy auth
        ({"proxy_auth": {"enabled": False}}, 403, "not allowed"),
        ({"rerun": {}}, 403, "not allowed"),
        ({"rerun": {"changes": {"users": ["alice"]}}}, 400, "isn't configured"),
    ],
)
def test_off(tmp_path: Path, off: dict, status: int, message: str) -> None:
    jobs = [_job("build", program=_argv(_word(tmp_path, "old")))]
    with _alice(jobs, _cfg(tmp_path) | off) as (svc, client):
        run_id = _schedule(client, "build", LATER)

        res = client.post(f"/api/v1/runs/{run_id}/rerun", json={"changes": {"env": "new"}})

        assert res.status_code == status
        assert message in res.json()["error"]
        assert list(client.get("/api/v1/jobs/build/runs").json()["runs"]) == [run_id]
        assert client.get(f"/api/v1/runs/{run_id}/rerun_changes").json() == {}
