from pathlib import Path
import runpy

import ora
import pytest

from apsis.cond.dependency import Dependency, PinnedDependency
from apsis.runs import Instance, Run, RunStore
from apsis.sqlite import SqliteDB
from apsis.states import State

SCRIPT = Path(__file__).parents[2] / "scripts" / "rollback-rerun-batches.py"


def test_rollback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture
) -> None:
    path = tmp_path / "apsis.db"
    SqliteDB.create(path)
    run_store = RunStore(SqliteDB.open(path), lookback=None)
    args = {"date": "2026-01-02"}
    states = {State.success, State.skipped}
    run_ids = []
    for state in (State.waiting, State.success):
        run = Run(Instance("load", args))
        run.conds = [PinnedDependency("extract", args, run_id="r999", states=states)]
        run_store.add(run)
        run.state = state
        run_store.update(run, ora.now())
        run_ids.append(run.run_id)
    monkeypatch.setattr("sys.argv", [str(SCRIPT), str(path)])

    for changed in (2, 0):
        runpy.run_path(str(SCRIPT), run_name="__main__")

        assert capsys.readouterr().out == f"changed {changed} runs\n"
        run_store = RunStore(SqliteDB.open(path), lookback=None)
        for run_id in run_ids:
            (cond,) = run_store.get(run_id)[1].conds
            assert type(cond) is Dependency
            assert (cond.job_id, cond.args, cond.states) == ("extract", args, states)
