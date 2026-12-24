"""
Turns pinned dependencies into plain ones, so an Apsis without rerun batches can read the database.
A waiting run then waits on any run of its upstream.  Run with Apsis stopped.
"""

from argparse import ArgumentParser
from contextlib import closing
from pathlib import Path

import ujson

from apsis.sqlite import SqliteDB


def main() -> None:
    parser = ArgumentParser()
    parser.add_argument("path", metavar="DB-PATH", type=Path, help="db file to rewrite")
    args = parser.parse_args()

    with closing(SqliteDB.open(args.path, timeout=120)) as db:
        conn = db.conn
        rows = conn.execute(
            "SELECT rowid, conds FROM runs WHERE conds LIKE '%pinned_dependency%'"
        ).fetchall()
        count = 0
        for rowid, conds_json in rows:
            conds = ujson.loads(conds_json)
            pinned = [c for c in conds if c["type"] == "pinned_dependency"]
            for cond in pinned:
                cond["type"] = "dependency"
                del cond["run_id"]
            if pinned:
                conn.execute(
                    "UPDATE runs SET conds = ? WHERE rowid = ?", (ujson.dumps(conds), rowid)
                )
                count += 1
        conn.commit()

    print(f"changed {count} runs")


if __name__ == "__main__":
    main()
