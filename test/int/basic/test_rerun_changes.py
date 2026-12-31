"""
Tests rerunning a run on a different env.
"""

from collections.abc import Iterator
from contextlib import contextmanager
import json
from pathlib import Path

import httpx

from apsis.jobs import Job, Retry
from apsis.runs import join_args
from procstar_instance import ApsisService
from test_downstream import DATE, _job, _service
from test_rerun_batch import _read_created
from test_unix_socket import run_log

# -------------------------------------------------------------------------------

LATER = "2100-01-01T00:00:00Z"


def _word(tmp_path: Path, env: str) -> str:
    return f"{tmp_path}/envs/{env}/bin/run"


def _make_envs(tmp_path: Path) -> None:
    """Makes envs that echo their name and args, where only broken fails."""
    for env, code in (("old", 0), ("new", 0), ("broken", 1)):
        path = Path(_word(tmp_path, env))
        path.parent.mkdir(parents=True)
        path.write_text(f'#!/bin/sh\necho {env} "$@"\nexit {code}\n')
        path.chmod(0o755)


def _argv(word: str, *args: str) -> dict:
    return {"type": "procstar", "argv": [word, *args], "group_id": "default"}


def _cfg(tmp_path: Path, pattern: str = "[a-z]+", *, command: bool = False) -> dict:
    env = {"path": _word(tmp_path, "{env}"), "pattern": pattern}
    changes = {"users": ["alice"], "env": env, "command": command}
    return {"proxy_auth": {"enabled": True}, "rerun": {"changes": changes}}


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


def _output(client: httpx.Client, run_id: str) -> str:
    return client.get(f"/api/v1/runs/{run_id}/output/output").text


def test_rerun_through_agent(tmp_path: Path) -> None:
    _make_envs(tmp_path)
    old_word, word = _word(tmp_path, "old"), _word(tmp_path, "broken")
    job = _job("build", program=_argv(old_word, "{{ date }}", "x y"))
    job.retry = Retry(1, 1)
    with _alice([job], _cfg(tmp_path, command=True)) as (svc, client), svc.agent():
        old = _schedule(client, "build")
        program = svc.wait_run(old)["program"]

        # the proxy's user is cut at the @ and lowercased
        proxy_user = {"X-Remote-User": "Alice@EXAMPLE.COM"}
        body = {"changes": {"env": "broken"}}
        res = client.post(f"/api/v1/runs/{old}/rerun", json=body, headers=proxy_user)
        new = _new_run_id(res)

        assert res.json()["show_run_id"] == new
        run = svc.wait_run(new)
        assert run["state"] == "failure"
        assert _output(client, new) == f"broken {DATE} x y\n"
        argv = [word, DATE, "x y"]
        assert run["program"] == program | {"argv": argv, "str": join_args(argv)}
        env = {"from": "old", "to": "broken", "from_path": old_word, "path": word}
        assert run["meta"]["rerun_changes"] == {"user": "alice", "env": env}
        message = f"scheduled as rerun of {old} with env broken instead of old by alice"
        assert message in run_log(client, new)

        retry_id = run["meta"]["retry"]["next"]
        retry = svc.wait_run(retry_id)
        assert _output(client, retry_id) == f"broken {DATE} x y\n"
        assert retry["meta"]["rerun_changes"] == run["meta"]["rerun_changes"]

        # a plain rerun goes back to the job's command
        plain = _new_run_id(client.post(f"/api/v1/runs/{new}/rerun"))
        assert svc.wait_run(plain)["program"] == program

        # an edited command runs with no shell and no template expansion
        command = f"{_word(tmp_path, 'new')} $HOME ';' '{{{{ 7 * 6 }}}}'"
        body = {"changes": {"command": command}}
        edited = _new_run_id(client.post(f"/api/v1/runs/{old}/rerun", json=body))
        assert svc.wait_run(edited)["state"] == "success"
        assert _output(client, edited) == "new $HOME ; {{ 7 * 6 }}\n"


def test_batch_changes_only_the_run(tmp_path: Path) -> None:
    word = _word(tmp_path, "old")
    jobs = [_job("build", program=_argv(word)), _job("child", "build", program=_argv(word))]
    with _alice(jobs, _cfg(tmp_path)) as (svc, client):
        olds = [_schedule(client, j.job_id, LATER) for j in jobs]
        for run_id in olds:
            client.post(f"/api/v1/runs/{run_id}/skip")
        body = {"changes": {"env": "new"}, "downstream": "everything"}

        res = client.post(f"/api/v1/runs/{olds[0]}/rerun", json=body)

        batch = _read_created(svc, res.json()["rerun_batch"]["id"])
        new, new_child = (svc.get_run(r["run_id"]) for r in batch["runs"])
        assert new["program"]["argv"] == [_word(tmp_path, "new")]
        assert new_child["program"]["argv"] == [word]


def test_refused(tmp_path: Path) -> None:
    old_word = _word(tmp_path, "old")
    # loose enough for path parts, unprintable characters and part of a name to get through
    pattern = "[^0-9]+"
    with _alice([_job("build", program=_argv(old_word))], _cfg(tmp_path, pattern)) as (svc, client):
        # a run can't be scheduled with a record of changes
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

        url = f"/api/v1/runs/{run_id}/rerun"
        changes_url = f"/api/v1/runs/{run_id}/rerun_changes"
        change = {"changes": {"env": "new"}}
        bob = {"X-Remote-User": "bob"}
        assert client.get(changes_url).json() == {"env": {"current": "old", "pattern": pattern}}
        assert client.get(changes_url, headers=bob).json() == {}
        assert client.get("/api/v1/runs/r999/rerun_changes").status_code == 404
        for body, message in (
            ({"changes": None}, "changes must be an object"),
            ({"changes": {}}, "missing key: env"),
            ({"changes": {"env": "new", "argv": ["x"]}}, "unexpected keys: argv"),
            ({"changes": {"env": "new1"}}, "doesn't match"),
            ({"changes": {"env": "a/b"}}, "isn't a printable single path part"),
            ({"changes": {"env": "a\ud800b"}}, "isn't a printable single path part"),
            (change | {"command": "x"}, "unexpected keys: command"),
            (change | {"rerun_root": False}, "unless rerun_root is true"),
        ):
            # httpx can't encode a lone surrogate, so send it escaped
            res = client.post(url, content=json.dumps(body))
            assert res.status_code == 400, (body, res.text)
            assert message in res.json()["error"], body
        assert list(client.get("/api/v1/jobs/build/runs").json()["runs"]) == [run_id]

        (svc.jobs_dir / "build.yaml").unlink()
        assert client.post("/api/control/reload_jobs").status_code == 200
        res = client.post(url, json=change)
        assert res.status_code == 400
        assert "can't bind the job" in res.json()["error"]
        assert client.get(changes_url).json() == {}
        # who may is checked before the job
        assert client.post(url, json=change, headers=bob).status_code == 403
