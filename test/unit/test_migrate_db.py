import importlib.util
from pathlib import Path
from types import ModuleType

import pytest

from apsis.sqlite import SqliteDB

SCRIPT = Path(__file__).parents[2] / "scripts" / "migrate-db.py"


@pytest.fixture(scope="module")
def migrate_db() -> ModuleType:
    spec = importlib.util.spec_from_file_location("migrate_db", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def indexes(path: Path) -> set[str]:
    rows = SqliteDB.open(path).conn.execute("SELECT name FROM sqlite_master WHERE type = 'index'")
    return {name for (name,) in rows}


def test_migrate_2_8_0(tmp_path, migrate_db):
    path = tmp_path / "apsis.db"
    SqliteDB.create(path)
    assert {"idx_runs_schedule", "idx_runs_job_cover"} <= indexes(path)
    conn = SqliteDB.open(path).conn
    conn.execute("DROP INDEX idx_runs_schedule")
    conn.execute("DROP INDEX idx_runs_job_cover")
    conn.commit()

    db = SqliteDB.open(path)
    assert not db.run_db.has_window_indexes
    migrate_db.migrate_2_8_0(db)
    assert {"idx_runs_schedule", "idx_runs_job_cover"} <= indexes(path)

    # running again leaves the indexes alone
    migrate_db.migrate_2_8_0(db)
    assert {"idx_runs_schedule", "idx_runs_job_cover"} <= indexes(path)


def test_migrate_2_11_0(tmp_path, migrate_db):
    path = tmp_path / "apsis.db"
    SqliteDB.create(path)
    assert "idx_runs_timestamp" in indexes(path)

    conn = SqliteDB.open(path).conn
    conn.execute("DROP INDEX idx_runs_timestamp")
    conn.commit()

    db = SqliteDB.open(path)
    migrate_db.migrate_2_11_0(db)
    assert "idx_runs_timestamp" in indexes(path)

    # running again leaves the index alone
    migrate_db.migrate_2_11_0(db)
    assert "idx_runs_timestamp" in indexes(path)


def test_migrate_2_12_0(tmp_path: Path, migrate_db: ModuleType) -> None:
    path = tmp_path / "apsis.db"
    SqliteDB.create(path)
    assert "idx_run_summary_batch" in indexes(path)

    conn = SqliteDB.open(path).conn
    conn.execute("DROP INDEX idx_run_summary_batch")
    conn.commit()

    db = SqliteDB.open(path)
    assert not db.run_summary_db.has_batch_index
    migrate_db.migrate_2_12_0(db)
    assert SqliteDB.open(path).run_summary_db.has_batch_index

    # running again leaves the index alone
    migrate_db.migrate_2_12_0(db)
    assert "idx_run_summary_batch" in indexes(path)


def test_main(tmp_path, migrate_db, monkeypatch):
    path = tmp_path / "apsis.db"
    SqliteDB.create(path)
    conn = SqliteDB.open(path).conn
    conn.execute("DROP INDEX idx_runs_schedule")
    conn.execute("DROP INDEX idx_run_summary_batch")
    conn.commit()

    monkeypatch.setattr("sys.argv", ["migrate-db.py", str(path)])
    migrate_db.main()
    db = SqliteDB.open(path)
    assert db.run_db.has_window_indexes
    assert db.run_summary_db.has_batch_index
