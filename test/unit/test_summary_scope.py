from types import SimpleNamespace

import ora
import pytest
import ujson

from apsis.run_window import JobFilter, WindowSpec
from apsis.runs import Instance, Run
from apsis.service import api, messages
from apsis.service.summary import (
    ALL_TYPES,
    MAX_JOB_IDS,
    SummaryScope,
    make_summary_predicate,
    parse_summary_scope,
)


class FakeJobs:
    def get_dependents(self, job_id):
        return frozenset({f"{job_id}/down"})


def parse(query_string):
    return parse_summary_scope(query_string, FakeJobs())


def test_parse_defaults():
    assert parse("init") == SummaryScope(init=True)
    assert parse("") == SummaryScope(init=False)
    assert not parse("init").scoped


def test_parse_types():
    scope = parse("init&types=job,agent_conn")
    assert scope.types == {"job", "agent_conn"}
    assert scope.job_ids is None
    assert scope.scoped


def test_parse_job_ids():
    scope = parse("job_id=a&job_id=b%2Fc&dependents_of=a")
    assert scope.job_ids == {"a", "b/c", "a/down"}
    assert scope.types == ALL_TYPES
    assert parse("dependents_of=a").job_ids == {"a/down"}


def test_parse_rerun_batches():
    scope = parse("init&types=run&rerun_batches")
    assert scope == SummaryScope(init=True, types=frozenset({"run"}), rerun_batches=True)
    assert parse("init&rerun_batches").scoped


def test_parse_window():
    scope = parse(
        "init&time=2026-10-14T12:00:00Z&limit=10&grouping=0&path=a&keyword=X&label=l"
        "&state=failure&arg=x=1&arg=y"
    )
    assert scope == SummaryScope(
        init=True,
        types=frozenset({"run"}),
        window=WindowSpec(
            anchor=ora.Time("2026-10-14T12:00:00Z"),
            limit=10,
            grouping=False,
            states=frozenset({"failure"}),
            args=(("x", "1"), ("y", None)),
            job_filter=JobFilter(path="a", keywords=("X",), labels=("l",)),
        ),
    )

    assert not parse("time=now&grouping=false").window.grouping
    assert parse("time=now&grouping=True").window.grouping
    # an empty path is no path filter
    assert parse("time=now&path=").window.job_filter == JobFilter()
    assert parse("time=now&limit=1").window.limit == 2

    scope = parse("time=now&types=job,run&job_id=a/x")
    assert scope.window == WindowSpec(job_ids=frozenset({"a/x"}))
    assert scope.types == {"job", "run"}


@pytest.mark.parametrize(
    "query_string",
    [
        "types=job,bogus",
        "&".join(f"job_id={i}" for i in range(MAX_JOB_IDS + 1)),
        "&".join(f"job_id={i}" for i in range(MAX_JOB_IDS)) + "&dependents_of=a",
        "time=bogus",
        "time=now&limit=0",
        "time=now&limit=1001",
        "time=now&state=bogus",
        "time=now&limit=1&limit=2",
        "time=now&grouping=maybe",
        "rerun_batches&job_id=a",
        "rerun_batches&time=now",
    ],
)
def test_parse_invalid(query_string):
    with pytest.raises(ValueError):
        parse(query_string)


MSGS = [
    {"type": "job", "job": {"job_id": "a"}},
    {"type": "job_add", "job": {"job_id": "b"}},
    {"type": "job_delete", "job_id": "a"},
    {"type": "agent_conn", "conn": {}},
    {"type": "agent_conn_delete", "conn_id": "c"},
    {"type": "run_summary", "run_summary": {"job_id": "a"}},
    {"type": "run_transition", "run_summary": {"job_id": "b"}},
    {"type": "run_delete", "run_id": "r1", "job_id": "a"},
    {"type": "run_log", "run_id": "r1"},
]


@pytest.mark.parametrize(
    "scope, passed",
    [
        (SummaryScope(init=True), [0, 1, 2, 3, 4, 5, 6, 7]),
        (SummaryScope(init=True, types=frozenset({"job", "agent_conn"})), [0, 1, 2, 3, 4]),
        (SummaryScope(init=True, job_ids=frozenset({"a"})), [0, 2, 3, 4, 5, 7]),
    ],
)
def test_predicate(scope, passed):
    predicate = make_summary_predicate(scope)
    assert [i for i, m in enumerate(MSGS) if predicate(m)] == passed


def test_window_predicate():
    predicate = make_summary_predicate(parse("time=now&path=a&label=l&arg=x=1"))

    def run(job_id: str, args: dict[str, str], labels: tuple[str, ...] = ("l",)) -> dict:
        return {
            "type": "run_transition",
            "run_summary": {"job_id": job_id, "args": args, "labels": list(labels)},
        }

    # runs match on their own job id and labels, even for jobs that are gone
    assert predicate(run("a/gone", {"x": "1"}))
    assert not predicate(run("a/x", {"x": "2"}))
    assert not predicate(run("b/x", {"x": "1"}))
    assert not predicate(run("ab/x", {"x": "1"}))
    assert not predicate(run("a/x", {"x": "1"}, labels=()))
    assert predicate({"type": "run_delete", "run_id": "r1", "job_id": "a/x"})
    assert not predicate({"type": "job_add", "job": {"job_id": "a/z", "metadata": {}}})


def test_rerun_batches_predicate():
    predicate = make_summary_predicate(parse("rerun_batches"))
    run = {"job_id": "a", "rerun_batch": {"id": "b1"}}
    assert predicate({"type": "run_transition", "run_summary": run})
    # only the run messages of runs outside a batch are dropped
    assert [i for i, m in enumerate(MSGS) if predicate(m)] == [0, 1, 2, 3, 4, 7]


def test_run_delete_job_id():
    assert messages.make_run_delete(Run(Instance("a", {})))["job_id"] == "a"


@pytest.mark.asyncio
async def test_scope_failure_sends_error(monkeypatch):
    """A scope that fails to build for any reason gets a summary_error and a close."""

    def fail(query_string: str, jobs: object) -> None:
        raise RuntimeError("boom")

    monkeypatch.setattr(api, "parse_summary_scope", fail)
    sent, closed = [], []

    async def send(data: str) -> None:
        sent.append(ujson.loads(data))

    async def close(code: int, reason: str) -> None:
        closed.append(code)

    request = SimpleNamespace(
        app=SimpleNamespace(apsis=SimpleNamespace(jobs=None)),
        socket=("127.0.0.1", 1),
        ctx=SimpleNamespace(user=None),
        query_string="init&dependents_of=a",
    )
    await api.websocket_summary(request, SimpleNamespace(send=send, close=close))
    assert [m["type"] for msgs in sent for m in msgs] == ["summary_error"]
    assert closed == [1011]
