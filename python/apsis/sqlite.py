"""
Persistent state stored in a sqlite file.
"""

from collections.abc import Sequence, Set
import contextlib
import json
import logging
import ora
from pathlib import Path
import sqlalchemy as sa
from typing import Iterable
import ujson
from typing import Iterator

from .actions.base import Action
from .cond.base import Condition
from .jobs import jso_to_job, job_to_jso
from .lib import itr, py
from .lib.timing import Timer
from .runs import SUMMARY_PAGE_SIZE, Instance, Run, RunBrief, run_number
from .states import State
from .program import Program, Output, OutputMetadata

log = logging.getLogger(__name__)

# FIXME: For next schema migration:
# - remove runs.rerun column
# - remove runs.message column
# - remove runs.expected column
# - move runs.meta into its own table
# - rename run_history to run_log

# -------------------------------------------------------------------------------

# We store times as float seconds from the epoch.


def dump_time(time):
    return time - ora.UNIX_EPOCH


def load_time(time):
    return ora.UNIX_EPOCH + time


@contextlib.contextmanager
def disposing(engine):
    """
    Context manager for `Engine.dispose()`.
    """
    try:
        yield engine
    finally:
        engine.dispose()


def _make_run_id(rowid):
    return f"r{rowid}"


# SQLite implicitly includes a 'rowid' column in each table, which SA doesn't
# automatically include in the schema.
COL_ROWID = sa.literal_column("rowid")

METADATA = sa.MetaData()

# -------------------------------------------------------------------------------

TBL_CLOCK = sa.Table(
    "clock",
    METADATA,
    sa.Column("time", sa.Float(), nullable=False),
)


class ClockDB:
    """
    Stores the most recent application time.
    """

    # We use a DB-API connection and SQL statements because it's faster than
    # the SQLAlchemy ORM.

    def __init__(self, engine):
        self.__connection = engine.connect().connection

        ((length,),) = self.__connection.execute("SELECT COUNT(*) FROM clock")
        if length == 0:
            time = ora.now() - ora.UNIX_EPOCH
            self.__connection.execute("INSERT INTO clock VALUES (?)", (time,))
            self.__connection.commit()
        else:
            assert length == 1

    def get_time(self):
        ((time,),) = self.__connection.execute("SELECT time FROM clock")
        return time + ora.UNIX_EPOCH

    def set_time(self, time):
        time -= ora.UNIX_EPOCH
        self.__connection.execute("UPDATE clock SET time = ?", (time,))
        self.__connection.commit()


# -------------------------------------------------------------------------------


def _get_max_run_id_number(engine):
    """
    Returns the number of the largest run ID in any table that refers to runs,
    or 0 if there are no rows.
    """
    rows = tuple(
        engine.execute(
            """
        SELECT MAX(run_id)
          FROM (
                SELECT MAX(CAST(SUBSTRING(run_id, 2) AS INTEGER)) AS run_id
                  FROM runs
                 UNION
                SELECT MAX(CAST(SUBSTRING(run_id, 2) AS INTEGER)) AS run_id
                  FROM run_history
                 UNION
                SELECT MAX(CAST(SUBSTRING(run_id, 2) AS INTEGER)) AS run_id
                  FROM output
               )
        """
        )
    )
    if len(rows) == 0:
        log.warning
        return 0
    else:
        ((run_id_number,),) = rows
        return run_id_number


class RunIDDB:
    """
    Stores the next available run ID.

    A run ID is of the form `r#`, where the integer # increments sequentially.
    """

    TABLE = sa.Table(
        "next_run_id",
        METADATA,
        sa.Column("number", sa.Integer(), nullable=False),
    )

    INTERVAL = 64

    @staticmethod
    def initialize(engine):
        with engine.connect() as conn:
            conn.connection.execute("INSERT INTO next_run_id VALUES (1)")
            conn.connection.commit()

    def __init__(self, engine):
        self.__engine = engine
        self.TABLE.create(engine, checkfirst=True)

        with self.__engine.connect() as conn:
            rows = tuple(conn.execute(sa.text("SELECT number FROM next_run_id")))
        if len(rows) == 0:
            log.warning("no next_run_id; migrating")
            # For backward compatibility, determine the largest run ID used.
            # FIXME: Remove this after migration.
            self.__db_next = _get_max_run_id_number(engine) + 1
            # Store it.
            with self.__engine.connect() as conn:
                conn.connection.execute("INSERT INTO next_run_id VALUES (?)", (self.__db_next,))
                conn.connection.commit()
            log.info(f"next run ID: r{self.__db_next}")

        else:
            ((self.__db_next,),) = rows
            log.info(f"next run ID: r{self.__db_next}")

        # Start generating run IDs from the next available.
        self.__next = self.__db_next

    def get_next_run_id(self):
        run_id = _make_run_id(self.__next)
        self.__next += 1
        if self.__db_next < self.__next:
            # Increment by more than one, to decrease database writes.  If we
            # restart now, we'll skip over some run IDs, but that's OK; we're
            # not going to run out of them.
            self.__db_next += self.INTERVAL
            with self.__engine.connect() as conn:
                res = conn.connection.execute(
                    "UPDATE next_run_id SET number = ?", (self.__db_next,)
                )
                assert res.rowcount == 1
                conn.connection.commit()

        return run_id


# -------------------------------------------------------------------------------

TBL_JOBS = sa.Table(
    "jobs",
    METADATA,
    sa.Column("job_id", sa.String(), nullable=False),
    sa.Column("job", sa.String(), nullable=False),
)


class JobDB:
    """
    Deprecated.

    Ad hoc runs serialize the entire job in the run; this table isn't needed.
    """

    def __init__(self, engine):
        self.__engine = engine

    def insert(self, job):
        # FIXME: Check that the job ID doesn't exist already
        with self.__engine.begin() as conn:
            conn.execute(
                TBL_JOBS.insert().values(
                    job_id=job.job_id,
                    job=ujson.dumps(job_to_jso(job)),
                )
            )

    def get(self, job_id):
        with self.__engine.begin() as conn:
            query = sa.select([TBL_JOBS]).where(TBL_JOBS.c.job_id == job_id)
            rows = list(conn.execute(query))
            assert len(rows) <= 1

            if len(rows) == 0:
                raise LookupError(job_id)
            else:
                ((_, job),) = rows
                return jso_to_job(ujson.loads(job), job_id)

    def query(self, *, ad_hoc=None):
        query = sa.select([TBL_JOBS])
        with self.__engine.begin() as conn:
            for job_id, job in conn.execute(query):
                # FIXME: Filter ad hoc jobs in the query.
                try:
                    job = jso_to_job(ujson.loads(job), job_id)
                except Exception as exc:
                    logging.error(f"failed to load job from DB: {exc}")
                    continue
                if ad_hoc is None or job.ad_hoc == ad_hoc:
                    yield job


# -------------------------------------------------------------------------------


def canonical_args_json(args) -> str:
    """
    Serializes run args to the canonical JSON form used for storage and lookup.

    Uses stdlib json (byte-stable across Python versions) with sorted keys. All writers to runs.args and callers of
    RunDB.query/count_runs with an exact-match args predicate must produce args through this function, or equality
    lookups will silently miss rows.
    """
    return json.dumps(
        {str(k): str(v) for k, v in args.items()},
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )


def _args_path(param: str) -> str:
    """Returns the JSON path of `param` in run args."""
    # escape key for json path to handle dots, quotes, etc
    return '$."' + param.replace('"', '\\"') + '"'


TBL_RUNS = sa.Table(
    "runs",
    METADATA,
    sa.Column("rowid", sa.Integer(), primary_key=True),
    sa.Column("run_id", sa.String(), nullable=False),
    sa.Column("timestamp", sa.Float(), nullable=False),
    sa.Column("job_id", sa.String(), nullable=False),
    sa.Column("args", sa.String(), nullable=False),
    sa.Column("state", sa.String(), nullable=False),
    sa.Column("program", sa.String(), nullable=True),
    sa.Column("times", sa.String(), nullable=False),
    sa.Column("meta", sa.String(), nullable=False),
    sa.Column("message", sa.String(), nullable=True),
    sa.Column("run_state", sa.String(), nullable=True),
    sa.Column("rerun", sa.String(), nullable=True),  # FIXME: Unused.
    sa.Column("expected", sa.Boolean(), nullable=True),
    sa.Column("conds", sa.String(), nullable=True),
    sa.Column("actions", sa.String(), nullable=True),
)

# compound index for condition queries (max_running, skip_duplicate, dependency)
# that filter on job_id + args. Args are stored with sorted keys, so equality on
# the raw JSON string is a direct index lookup.
sa.Index("idx_runs_job_args", TBL_RUNS.c.job_id, TBL_RUNS.c.args)

# index for keyset paging so a job's newest runs below a cursor are an index seek
# not a scan and sort
# rowid is the immutable run number so it is a stable cursor
sa.Index("idx_runs_job_rowid", TBL_RUNS.c.job_id, TBL_RUNS.c.rowid)
# a job's runs by rowid with their run IDs and timestamps
sa.Index(
    "idx_runs_job_cover",
    TBL_RUNS.c.job_id,
    TBL_RUNS.c.rowid,
    TBL_RUNS.c.run_id,
    TBL_RUNS.c.timestamp,
)
sa.Index("idx_runs_timestamp", TBL_RUNS.c.timestamp)

# schedule time of a run, written the same as idx_runs_schedule
SCHEDULE_TIME_SQL = "json_extract(times, '$.schedule')"
# labels of the job when the run was created
RUN_LABELS_SQL = "json_extract(meta, '$.job.labels')"
sa.Index("idx_runs_schedule", sa.func.json_extract(TBL_RUNS.c.times, "$.schedule"))
# indexes that run window queries name with INDEXED BY
WINDOW_INDEXES = frozenset({"idx_runs_schedule", "idx_runs_job_args"})

# columns that make up a run, in the order they're decoded
RUN_COLUMNS = (
    "rowid",
    "run_id",
    "timestamp",
    "job_id",
    "args",
    "state",
    "program",
    "conds",
    "actions",
    "times",
    "meta",
    "run_state",
)
TBL_RUNS_SELECT = sa.select([TBL_RUNS.columns[n] for n in RUN_COLUMNS])


class RunDB:
    # For runs in the database (either inserted into or loaded from), we stash
    # the sqlite rowid in the Run._rowid attribute.

    def __init__(self, engine):
        self.__engine = engine
        self.__connection = engine.raw_connection()
        # FIXME: Do we need to clean this up?
        self.has_window_indexes = self.__check_window_indexes()

    def __check_window_indexes(self) -> bool:
        """
        Returns true if every index in `WINDOW_INDEXES` exists.
        """
        rows = self.__connection.connection.execute(
            "SELECT name FROM sqlite_master WHERE type = 'index'"
        ).fetchall()
        return WINDOW_INDEXES <= {name for (name,) in rows}

    def __read(self, sql: str, params: tuple) -> list[tuple]:
        """Returns the rows of `sql` and then ends any open transaction."""
        con = self.__connection.connection
        rows = con.execute(sql, params).fetchall()
        # a failed write leaves one open, and reading in it blocks checkpoints and later writes
        con.commit()
        return rows

    @staticmethod
    def __build_where(
        *,
        run_ids=None,
        job_id=None,
        state=None,
        args=None,
        with_args=None,
        min_timestamp=None,
        schedule_since=None,
        schedule_until=None,
    ):
        """
        Build WHERE clause for run queries.

        Returns a SQLAlchemy expression suitable for use in WHERE clauses.
        """
        where = []
        if run_ids is not None:
            # convert "r123" to 123 for indexed rowid column; malformed
            # run_ids match no rows (mirrors main's behavior for unknown IDs).
            rowids = []
            for run_id in run_ids:
                try:
                    rowids.append(run_number(run_id))
                except ValueError:
                    pass
            where.append(TBL_RUNS.c.rowid.in_(rowids))
        if job_id is not None:
            where.append(TBL_RUNS.c.job_id == job_id)
        if state is not None:
            states = py.tupleize(state)
            where.append(TBL_RUNS.c.state.in_([s.name for s in states]))
        if args is not None:
            # Args are canonicalized on write, so an equality check on the JSON
            # string is a direct index lookup on idx_runs_job_args.
            where.append(TBL_RUNS.c.args == canonical_args_json(args))
        elif with_args is not None:
            with_args = {str(k): str(v) for k, v in with_args.items()}
            for k, v in with_args.items():
                where.append(sa.func.json_extract(TBL_RUNS.c.args, _args_path(k)) == v)
        if min_timestamp is not None:
            where.append(TBL_RUNS.c.timestamp >= dump_time(min_timestamp))
        # filter on schedule time from the times json, compared as iso strings
        if schedule_since is not None:
            where.append(
                sa.func.json_extract(TBL_RUNS.c.times, "$.schedule")
                >= str(ora.Time(schedule_since))
            )
        if schedule_until is not None:
            where.append(
                sa.func.json_extract(TBL_RUNS.c.times, "$.schedule") < str(ora.Time(schedule_until))
            )

        return sa.and_(*where)

    @staticmethod
    def __decode_rows(cursor):
        for (
            rowid,
            run_id,
            timestamp,
            job_id,
            args,
            state,
            program,
            conds,
            actions,
            times,
            meta,
            run_state,
        ) in cursor:
            program = None if program is None else Program.from_jso(ujson.loads(program))
            conds = None if conds is None else [Condition.from_jso(c) for c in ujson.loads(conds)]
            actions = (
                None if actions is None else [Action.from_jso(a) for a in ujson.loads(actions)]
            )

            times = ujson.loads(times)
            times = {n: ora.Time(t) for n, t in times.items()}

            args = ujson.loads(args)
            inst = Instance(job_id, args)
            run = Run(inst)

            run.run_id = run_id
            run.timestamp = load_time(timestamp)
            run.state = State[state]
            run.program = program
            run.conds = conds
            run.actions = actions
            run.times = times
            run.meta = ujson.loads(meta)
            run.run_state = ujson.loads(run_state)
            run._rowid = rowid
            yield run

    @staticmethod
    def __query_runs(conn, expr):
        return RunDB.__decode_rows(conn.execute(TBL_RUNS_SELECT.where(expr)))

    def upsert(self, run: Run, *, summary_db: "RunSummaryDB | None" = None) -> None:
        """Saves `run`, with its summary in the same commit if `summary_db` is not none."""
        assert not run.expected
        rowid = run_number(run.run_id)

        program = None if run.program is None else ujson.dumps(run.program.to_jso())
        conds = None if run.conds is None else ujson.dumps([c.to_jso() for c in run.conds])
        actions = None if run.actions is None else ujson.dumps([a.to_jso() for a in run.actions])

        times = {n: str(t) for n, t in run.times.items()}

        # We use SQL instead of SQLAlchemy for performance.
        con = self.__connection.connection
        values = (
            run.run_id,
            dump_time(run.timestamp),
            run.inst.job_id,
            canonical_args_json(run.inst.args),
            run.state.name,
            program,
            conds,
            actions,
            ujson.dumps(times),
            ujson.dumps(run.meta),
            ujson.dumps(run.run_state),
            rowid,
        )

        # Get the rowid; if it's missing, this run isn't in the table.
        try:
            run._rowid

        except AttributeError:
            # This run isn't in the database yet.
            con.execute(
                """
                INSERT INTO runs (
                    run_id,
                    timestamp,
                    job_id,
                    args,
                    state,
                    program,
                    conds,
                    actions,
                    times,
                    meta,
                    run_state,
                    expected,
                    rowid
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?)
            """,
                values,
            )

        else:
            assert run._rowid == rowid
            # Update the existing row.
            changes = con.total_changes
            con.execute(
                """
                UPDATE runs SET
                    run_id      = ?,
                    timestamp   = ?,
                    job_id      = ?,
                    args        = ?,
                    state       = ?,
                    program     = ?,
                    conds       = ?,
                    actions     = ?,
                    times       = ?,
                    meta        = ?,
                    run_state   = ?
                WHERE rowid = ?
            """,
                values,
            )
            # We should have updated one row.
            assert con.total_changes == changes + 1

        # commits the run with its summary, or rolls both back if that fails
        with con:
            if summary_db is not None:
                summary_db.upsert(run, commit=False)
        # only once committed, so that a failed insert can be tried again
        run._rowid = rowid

    def get(self, run_id):
        try:
            rowid = run_number(run_id)
        except ValueError:
            # match main: unknown/malformed IDs are just LookupError, not 500.
            raise LookupError(f"no run: {run_id}")
        # sql instead of sqlalchemy for performance
        rows = self.__read(f"SELECT {', '.join(RUN_COLUMNS)} FROM runs WHERE rowid = ?", (rowid,))
        if len(rows) == 0:
            raise LookupError(f"no run: {run_id}")
        (run,) = self.__decode_rows(rows)
        return run

    def query(
        self,
        *,
        run_ids=None,
        job_id=None,
        state: Iterable[State] | State | None = None,
        args=None,
        with_args=None,
        min_timestamp=None,
    ):
        """
        :param run_ids:
          If not none, limits to runs with the specified run IDs.
        :param state:
          If not none, limits to runs in the specified state(s).
        :param args:
          If not none, limits to runs with exactly the specified args dict.
        :param with_args:
          If not none, limits to runs that contain at least these args.
          Ignored if args is also specified.
        :param min_timestamp:
          If not none, limits to runs with timestamp not less than this.
        """
        expr = self.__build_where(
            run_ids=run_ids,
            job_id=job_id,
            state=state,
            args=args,
            with_args=with_args,
            min_timestamp=min_timestamp,
        )
        with Timer() as timer:
            runs = list(self.__query_runs(self.__engine, expr))

        def fmt_params(**kwargs):
            return " ".join(f"{k}={v}" for k, v in kwargs.items() if v is not None)

        log.debug(
            f"query {fmt_params(run_ids=run_ids, job_id=job_id, state=state, args=args, with_args=with_args, min_timestamp=min_timestamp)} "
            f"→ {len(runs)} runs in {timer.elapsed:.3f}s"
        )
        return runs

    def query_paged(
        self,
        *,
        run_ids=None,
        job_id=None,
        state: Iterable[State] | State | None = None,
        args=None,
        with_args=None,
        min_timestamp=None,
        schedule_since=None,
        schedule_until=None,
        max_rowid=None,
        limit,
    ) -> list[Run]:
        """
        Returns one page of at most `limit` runs matching the filters, ordered
        by rowid descending.  The `(job_id, rowid)` index makes this an index
        seek, so keep `limit` small enough that the decode stays within the
        event loop's latency budget.

        :param max_rowid:
          If not None, limits to runs with rowid below it (the cursor).
        :param limit:
          Maximum number of runs to return.
        """
        expr = self.__build_where(
            run_ids=run_ids,
            job_id=job_id,
            state=state,
            args=args,
            with_args=with_args,
            min_timestamp=min_timestamp,
            schedule_since=schedule_since,
            schedule_until=schedule_until,
        )
        if max_rowid is not None:
            expr = sa.and_(expr, TBL_RUNS.c.rowid < max_rowid)
        query = TBL_RUNS_SELECT.where(expr).order_by(TBL_RUNS.c.rowid.desc()).limit(limit)
        with Timer() as timer:
            with self.__engine.connect() as conn:
                runs = list(self.__decode_rows(conn.execute(query)))
        log.debug(
            f"query_paged job_id={job_id} max_rowid={max_rowid} limit={limit} "
            f"→ {len(runs)} runs in {timer.elapsed:.3f}s"
        )
        return runs

    def __query_briefs(self, where: str, params: tuple) -> list[RunBrief]:
        """Returns a `RunBrief` for each run that sql `where` with `params` picks."""
        # sql instead of sqlalchemy for performance
        rows = self.__read(
            f"SELECT run_id, timestamp, job_id, args, state, {SCHEDULE_TIME_SQL},"
            f" json_extract(meta, '$.state_reason'), conds FROM runs WHERE {where}",
            params,
        )
        return [
            RunBrief(
                run_id,
                Instance(job_id, ujson.loads(args)),
                load_time(timestamp),
                {} if schedule is None else {"schedule": ora.Time(schedule)},
                State[state],
                {"state_reason": state_reason},
                conds,
            )
            for run_id, timestamp, job_id, args, state, schedule, state_reason, conds in rows
        ]

    def query_briefs(self, run_ids: Iterable[str]) -> list[RunBrief]:
        """Returns the briefs of `run_ids`."""
        rowids = json.dumps([run_number(i) for i in run_ids])
        return self.__query_briefs("rowid IN (SELECT value FROM json_each(?))", (rowids,))

    def page_briefs(self, job_id: str, *, max_rowid: int | None, limit: int) -> list[RunBrief]:
        """Returns the briefs of up to `limit` runs of `job_id` below `max_rowid`, newest first."""
        max_rowid = 2**63 - 1 if max_rowid is None else max_rowid
        return self.__query_briefs(
            "job_id = ? AND rowid < ? ORDER BY rowid DESC LIMIT ?", (job_id, max_rowid, limit)
        )

    def query_unmet(
        self, dependencies: Sequence[tuple[Instance, Set[State]]], *, busy: Set[State]
    ) -> list[tuple[Instance, Set[State]]]:
        """Returns the instance and states pairs with no run in one of the states or `busy`."""
        values = json.dumps(
            [
                (i.job_id, canonical_args_json(i.args), [s.name for s in states | busy])
                for i, states in dependencies
            ],
            ensure_ascii=False,
        )
        # one statement that seeks idx_runs_job_args for each pair, stopping at a run that counts
        rows = self.__read(
            "SELECT key FROM json_each(?) AS pair WHERE NOT EXISTS"
            " (SELECT 1 FROM runs WHERE job_id = json_extract(pair.value, '$[0]')"
            " AND args = json_extract(pair.value, '$[1]')"
            " AND state IN (SELECT value FROM json_each(pair.value, '$[2]')))",
            (values,),
        )
        return [dependencies[k] for (k,) in rows]

    def get_newest_run_id(
        self, job_id: str, args: dict[str, str], *, busy: Iterable[State]
    ) -> str | None:
        """Returns the newest run ID of `job_id` with exactly `args`, unless one is `busy`."""
        # one read of the instance's runs through idx_runs_job_args
        ((rowid, is_busy),) = self.__read(
            "SELECT max(rowid), max(state IN (SELECT value FROM json_each(?))) FROM runs"
            " WHERE job_id = ? AND args = ?",
            (json.dumps([s.name for s in busy]), job_id, canonical_args_json(args)),
        )
        return None if rowid is None or is_busy else _make_run_id(rowid)

    def query_run_ids(
        self,
        *,
        job_id: str,
        args: dict[str, str] | None = None,
        with_args: dict[str, str] | None = None,
        limit: int,
    ) -> list[str]:
        """Returns up to `limit` IDs of `job_id` runs that `query` would match, from the index."""
        # sql instead of sqlalchemy for performance
        where, params = ["job_id = ?"], [job_id]
        if args is not None:
            where.append("args = ?")
            params.append(canonical_args_json(args))
        else:
            for k, v in (with_args or {}).items():
                where.append("json_extract(args, ?) = ?")
                params += (_args_path(k), v)
        rows = self.__read(
            "SELECT rowid FROM runs INDEXED BY idx_runs_job_args"
            f" WHERE {' AND '.join(where)} LIMIT ?",
            (*params, limit),
        )
        return [_make_run_id(rowid) for (rowid,) in rows]

    @staticmethod
    def __window_columns(labels: bool) -> str:
        """
        Returns window row columns, with run labels as a json array or null.
        """
        labels = RUN_LABELS_SQL if labels else "NULL"
        return f"rowid, run_id, {SCHEDULE_TIME_SQL}, job_id, args, state, timestamp, {labels}"

    def schedule_page(
        self,
        *,
        desc: bool,
        time: str,
        rowid: int | None,
        limit: int,
        labels: bool = False,
        min_time: str | None = None,
    ) -> list[tuple[int, str, str, str, str, str, float, str | None]]:
        """
        Returns up to `limit` window rows nearest `time` by schedule time.

        With `desc`, returns runs scheduled before `time`, latest first, else
        runs scheduled at or after it, earliest first.  To continue a walk,
        pass the schedule time and rowid of the last row as `time` and `rowid`.
        Requires idx_runs_schedule.

        :param labels:
          If true, include run labels.
        :param min_time:
          If not none, only runs scheduled at or after it.
        """
        E = SCHEDULE_TIME_SQL
        if desc:
            where = f"{E} < :t" if rowid is None else f"{E} <= :t AND ({E} < :t OR rowid < :r)"
            order = "DESC"
        else:
            where = f"{E} >= :t" if rowid is None else f"{E} >= :t AND ({E} > :t OR rowid > :r)"
            order = "ASC"
        if min_time is not None:
            where += f" AND {E} >= :m"
        return self.__connection.connection.execute(
            f"SELECT {self.__window_columns(labels)} FROM runs INDEXED BY idx_runs_schedule"
            f" WHERE {where} ORDER BY {E} {order}, rowid {order} LIMIT :n",
            {"t": time, "r": rowid, "n": limit, "m": min_time},
        ).fetchall()

    def job_page(
        self, job_id: str, *, max_rowid: int, limit: int, labels: bool = False
    ) -> list[tuple[int, str, str | None, str, str, str, float, str | None]]:
        """
        Returns up to `limit` window rows of `job_id` below `max_rowid`, by
        rowid descending.
        """
        return self.__connection.connection.execute(
            f"SELECT {self.__window_columns(labels)} FROM runs"
            " WHERE job_id = ? AND rowid < ? ORDER BY rowid DESC LIMIT ?",
            (job_id, max_rowid, limit),
        ).fetchall()

    def get_job_ids(self) -> list[str]:
        """
        Returns the job IDs of all runs.
        """
        # seeks the job ID index once per job instead of reading every run
        return [
            j
            for (j,) in self.__connection.connection.execute(
                "WITH RECURSIVE ids(job_id) AS (SELECT min(job_id) FROM runs"
                " UNION ALL SELECT (SELECT min(job_id) FROM runs WHERE job_id > ids.job_id)"
                " FROM ids WHERE ids.job_id IS NOT NULL)"
                " SELECT job_id FROM ids WHERE job_id IS NOT NULL"
            )
        ]

    def count_job_rows(self, job_ids: Iterable[str], cap: int) -> int:
        """
        Returns the number of runs of `job_ids`, counting at most `cap`.
        """
        ((count,),) = self.__connection.connection.execute(
            "SELECT count(*) FROM (SELECT 1 FROM runs"
            " WHERE job_id IN (SELECT value FROM json_each(?)) LIMIT ?)",
            (json.dumps(list(job_ids)), cap),
        ).fetchall()
        return count

    def group_stats(
        self,
        job_id: str,
        args: str,
        states: Iterable[str],
        min_timestamp: ora.Time | None,
        *,
        earliest: bool,
        labels: Iterable[str] = (),
    ) -> tuple[int | None, str | None, str | None, int]:
        """
        Returns the rowid, run ID, and schedule time of the earliest or latest
        run of `job_id` with canonical `args`, a schedule time, a state in
        `states`, all of `labels`, and a timestamp at least `min_timestamp`, by
        schedule time then rowid, and the number of such runs.
        """
        E = SCHEDULE_TIME_SQL
        labels = list(labels)
        where = (
            "job_id = :job_id AND args = :args AND state IN (SELECT value FROM json_each(:states))"
            f" AND timestamp >= :min_ts AND {E} IS NOT NULL"
        ) + "".join(
            f" AND EXISTS (SELECT 1 FROM json_each({RUN_LABELS_SQL}) WHERE value = :label{i})"
            for i in range(len(labels))
        )
        order = "ASC" if earliest else "DESC"
        row = self.__connection.connection.execute(
            f"SELECT rowid, run_id, {E},"
            f" (SELECT count(*) FROM runs INDEXED BY idx_runs_job_args WHERE {where})"
            f" FROM runs INDEXED BY idx_runs_job_args WHERE {where}"
            f" ORDER BY {E} {order}, rowid {order} LIMIT 1",
            {
                "job_id": job_id,
                "args": args,
                "states": json.dumps(list(states)),
                "min_ts": float("-inf") if min_timestamp is None else dump_time(min_timestamp),
                **{f"label{i}": label for i, label in enumerate(labels)},
            },
        ).fetchone()
        return (None, None, None, 0) if row is None else row

    def count_runs(
        self,
        *,
        run_ids=None,
        job_id=None,
        state: Iterable[State] | State | None = None,
        args=None,
        with_args=None,
        min_timestamp=None,
    ):
        """
        Parameters are the same as query(), but returns just the count.
        """
        expr = self.__build_where(
            run_ids=run_ids,
            job_id=job_id,
            state=state,
            args=args,
            with_args=with_args,
            min_timestamp=min_timestamp,
        )
        query = sa.select(sa.func.count()).select_from(TBL_RUNS).where(expr)
        with self.__engine.connect() as conn:
            return conn.execute(query).scalar()


# -------------------------------------------------------------------------------


# rerun batch of a run summary, written the same as idx_run_summary_batch_member
SUMMARY_BATCH_SQL = "json_extract(payload, '$.run_summary.rerun_batch')"

# only the first run of a batch has a time, and its number is the batch's
SUMMARY_BATCH_TIME_SQL = "json_extract(payload, '$.run_summary.rerun_batch.time')"
SUMMARY_BATCH_START_SQL = f"{SUMMARY_BATCH_TIME_SQL} IS NOT NULL"
SUMMARY_RUN_NUMBER_SQL = "CAST(substr(run_id, 2) AS INTEGER)"

# who started a batch, from which run and its args, written the same as idx_run_summary_batch_start
SUMMARY_BATCH_USER_SQL = "json_extract(payload, '$.run_summary.rerun_batch.user')"
SUMMARY_BATCH_RUN_ID_SQL = "json_extract(payload, '$.run_summary.rerun_batch.run_id')"
SUMMARY_BATCH_ARGS_SQL = "json_extract(payload, '$.run_summary.rerun_batch.args')"

# batch id, state and job of a run summary, written the same as idx_run_summary_batch_member
SUMMARY_BATCH_ID_SQL = "json_extract(payload, '$.run_summary.rerun_batch.id')"
SUMMARY_STATE_SQL = "json_extract(payload, '$.run_summary.state')"
SUMMARY_JOB_ID_SQL = "json_extract(payload, '$.run_summary.job_id')"

# picks the runs of one batch, the first condition being the index's so that sqlite can use it
SUMMARY_BATCH_MEMBER_SQL = f"{SUMMARY_BATCH_SQL} IS NOT NULL AND {SUMMARY_BATCH_ID_SQL}"

# indexes that rerun batch queries name
BATCH_INDEXES = {"idx_run_summary_batch_start", "idx_run_summary_batch_member"}


class RunSummaryDB:
    TABLE = sa.Table(
        "run_summary",
        METADATA,
        sa.Column("run_id", sa.String(), unique=True, nullable=False),
        sa.Column("timestamp", sa.Float, nullable=False),
        sa.Column("payload", sa.String(), nullable=False),
        # optimize for browser websocket connections that return a large range query in timestamp descending order
        # this is benchmarked to improve full query time by 1.5x and allows streaming sorted rows before the query
        # completes
        sa.Index("idx_timestamp", "timestamp"),
        # just the first run of each batch, with what the list filters batches by
        sa.Index(
            "idx_run_summary_batch_start",
            sa.text(SUMMARY_RUN_NUMBER_SQL),
            sa.text(SUMMARY_BATCH_USER_SQL),
            sa.text(SUMMARY_BATCH_TIME_SQL),
            sa.text(SUMMARY_BATCH_RUN_ID_SQL),
            sa.text(SUMMARY_BATCH_ARGS_SQL),
            sqlite_where=sa.text(SUMMARY_BATCH_START_SQL),
        ),
        # the runs of each batch, with states and jobs so counting and filtering them reads no rows
        sa.Index(
            "idx_run_summary_batch_member",
            sa.text(SUMMARY_BATCH_ID_SQL),
            "timestamp",
            sa.text(SUMMARY_STATE_SQL),
            sa.text(SUMMARY_JOB_ID_SQL),
            sqlite_where=sa.text(f"{SUMMARY_BATCH_SQL} IS NOT NULL"),
        ),
    )

    def __init__(self, engine):
        self.__engine = engine
        self.__connection = engine.connect().connection
        rows = self.__connection.connection.execute(
            "SELECT name FROM sqlite_master WHERE type = 'index'"
        ).fetchall()
        self.has_batch_index = {name for (name,) in rows} >= BATCH_INDEXES

    def upsert(self, run: Run, *, commit: bool = True) -> None:
        from .service.messages import make_run_summary

        payload = ujson.dumps(make_run_summary(run))
        self.__connection.connection.execute(
            """
            INSERT INTO run_summary (
               run_id,
               timestamp,
               payload
            )
            VALUES (?, ?, ?)
            ON CONFLICT (run_id)
            DO UPDATE SET
                timestamp = excluded.timestamp,
                payload = excluded.payload
            """,
            (run.run_id, dump_time(run.timestamp), payload),
        )
        if commit:
            self.__connection.connection.commit()

    def query(self, min_timestamp: ora.Time | None = None) -> Iterator[list[str]]:
        """
        Yields run summary payloads newest first, one list per DB page.
        """
        # Use independent paged queries to prevent holding a read cursor across the yield, which seems to cause
        # write-lock errors when paired with litestream. Note that his problem isn't fully understood and hasn't been
        # satisfactorily reproduced in isolation.

        # This query logic is passably-incorrect because it does not
        # fetch from a static snapshot; when summary timestamps are updated mid-iteration they will be missing from the
        # query. This is ok because the websocket summary endpoint replays all new updates during the query using the
        # summary publisher.
        max_ts = None
        while True:
            with self.__engine.begin() as conn:
                stmt = sa.select(self.TABLE.c.timestamp, self.TABLE.c.payload)
                if min_timestamp is not None:
                    stmt = stmt.where(self.TABLE.c.timestamp >= dump_time(min_timestamp))
                if max_ts is not None:
                    stmt = stmt.where(self.TABLE.c.timestamp < max_ts)
                stmt = stmt.order_by(self.TABLE.c.timestamp.desc())
                stmt = stmt.limit(SUMMARY_PAGE_SIZE)
                rows = conn.execute(stmt).fetchall()

            if not rows:
                break

            max_ts = rows[-1][0]
            count = len(rows)
            payloads = [r[1] for r in rows]
            del rows

            yield payloads

            del payloads
            if count < SUMMARY_PAGE_SIZE:
                break

    def query_batch_starts(
        self,
        before: int,
        limit: int,
        *,
        jobs: Sequence[str] = (),
        states: Sequence[State] = (),
        user: str | None = None,
        run_id: str | None = None,
        args: Sequence[tuple[str, str]] = (),
        since: ora.Time | None = None,
        until: ora.Time | None = None,
        ascending: bool = False,
    ) -> list[str]:
        """Returns first run summaries of the `limit` newest, or oldest, matching batches."""
        params: dict[str, int | str] = {"before": before, "limit": limit}
        where = ""
        # stored times are utc text, which sorts by time since + comes before . and the digits
        for name, condition, value in (
            ("user", f"{SUMMARY_BATCH_USER_SQL} =", user),
            ("since", f"{SUMMARY_BATCH_TIME_SQL} >=", since),
            ("until", f"{SUMMARY_BATCH_TIME_SQL} <", until),
        ):
            if value is not None:
                where += f" AND {condition} :{name}"
                params[name] = str(value)

        if run_id is not None:
            # started from the run, or the one batch the run's own summary says it is in
            where += f""" AND ({SUMMARY_BATCH_RUN_ID_SQL} = :run_id OR {SUMMARY_RUN_NUMBER_SQL} = (
                SELECT CAST(substr({SUMMARY_BATCH_ID_SQL}, 2) AS INTEGER)
                FROM run_summary WHERE run_id = :run_id
            ))"""
            params["run_id"] = run_id

        # names are compared as keys and never put in a json path
        # sqlite checks a scalar subquery before it looks up the run, unlike exists
        for i, (name, value) in enumerate(args):
            where += f""" AND :value{i} = (
                SELECT value FROM json_each({SUMMARY_BATCH_ARGS_SQL}) WHERE key = :arg{i}
            )"""
            params |= {f"arg{i}": name, f"value{i}": value}

        # conditions that one run of the batch meets together
        member = [f"instr({SUMMARY_JOB_ID_SQL}, :job{i}) > 0" for i in range(len(jobs))]
        params |= {f"job{i}": j for i, j in enumerate(jobs)}
        if states:
            member.append(f"{SUMMARY_STATE_SQL} IN (SELECT value FROM json_each(:states))")
            params["states"] = json.dumps([s.name for s in states])
        if member:
            where += f""" AND EXISTS (
                SELECT 1 FROM run_summary AS member INDEXED BY idx_run_summary_batch_member
                WHERE {SUMMARY_BATCH_MEMBER_SQL} = 'b' || CAST(substr(run_summary.run_id, 2) AS INTEGER)
                  AND {" AND ".join(member)}
            )"""

        # archiving removes runs but keeps their summaries, so skip batches whose first run is gone
        stmt = sa.text(f"""
            SELECT payload
            FROM run_summary INDEXED BY idx_run_summary_batch_start
            WHERE {SUMMARY_BATCH_START_SQL} AND {SUMMARY_RUN_NUMBER_SQL} < :before {where}
              AND EXISTS (
                  SELECT 1 FROM runs
                  WHERE runs.rowid = CAST(substr(run_summary.run_id, 2) AS INTEGER)
              )
            ORDER BY {SUMMARY_RUN_NUMBER_SQL} {"ASC" if ascending else "DESC"}
            LIMIT :limit
        """)
        with self.__engine.begin() as conn:
            return [p for (p,) in conn.execute(stmt, params)]

    def __query_batch(
        self, column: str, batch_id: str, clause: str = "", params: tuple = ()
    ) -> list[str]:
        """Returns `column` of each run of rerun batch `batch_id` that `clause` keeps."""
        rows = self.__connection.connection.execute(
            f"SELECT {column} FROM run_summary INDEXED BY idx_run_summary_batch_member"
            f" WHERE {SUMMARY_BATCH_MEMBER_SQL} = ? {clause}",
            (batch_id, *params),
        )
        return [v for (v,) in rows]

    def query_batch_run_ids(self, batch_id: str, since: ora.Time | None = None) -> list[str]:
        """Returns the run IDs of rerun batch `batch_id` changed at or after `since`, by number."""
        return self.__query_batch(
            "run_id",
            batch_id,
            f"AND timestamp >= ? ORDER BY {SUMMARY_RUN_NUMBER_SQL}",
            (float("-inf") if since is None else dump_time(since),),
        )

    def query_batch_states(self, batch_id: str) -> list[str]:
        """Returns the state of each run of rerun batch `batch_id`."""
        return self.__query_batch(SUMMARY_STATE_SQL, batch_id)

    def get_payloads(self, run_ids: Iterable[str]) -> dict[str, str]:
        """
        Returns summary payloads of `run_ids` by run ID, skipping missing runs.
        """
        return dict(
            self.__connection.connection.execute(
                "SELECT run_id, payload FROM run_summary"
                " WHERE run_id IN (SELECT value FROM json_each(?))",
                (json.dumps(list(run_ids)),),
            ).fetchall()
        )

    def query_labels(
        self, min_timestamp: ora.Time | None
    ) -> Iterator[list[tuple[str, str | None]]]:
        """
        Yields pages of the job ID and labels json of runs with timestamp at
        least `min_timestamp`.
        """
        ts = float("-inf") if min_timestamp is None else dump_time(min_timestamp)
        rowid = 0
        while rows := self.__connection.connection.execute(
            "SELECT timestamp, rowid, json_extract(payload, '$.run_summary.job_id'),"
            " json_extract(payload, '$.run_summary.labels') FROM run_summary"
            " WHERE (timestamp, rowid) > (?, ?) ORDER BY timestamp, rowid LIMIT ?",
            (ts, rowid, SUMMARY_PAGE_SIZE),
        ).fetchall():
            yield [(job_id, labels) for _, _, job_id, labels in rows]
            ts, rowid = rows[-1][:2]

    def query_job(
        self, job_id: str, *, min_timestamp: ora.Time | None, page_size: int
    ) -> Iterator[list[str]]:
        """
        Yields pages of summary payloads of `job_id` runs, newest run first.

        Each page reads the next `page_size` runs of the job in its own
        transaction and keeps those with timestamp at least `min_timestamp`.
        """
        stmt = sa.text("""
            SELECT r.rowid, s.payload
            FROM runs r
            LEFT JOIN run_summary s ON s.run_id = r.run_id AND r.timestamp >= :min_ts
            WHERE r.job_id = :job_id AND r.rowid < :max_rowid
            ORDER BY r.rowid DESC
            LIMIT :limit
        """)
        params = {
            "min_ts": float("-inf") if min_timestamp is None else dump_time(min_timestamp),
            "job_id": job_id,
            "max_rowid": 2**63 - 1,
            "limit": page_size,
        }
        while True:
            with self.__engine.begin() as conn:
                rows = conn.execute(stmt, params).fetchall()
            payloads = [p for _, p in rows if p is not None]
            yield payloads
            if len(rows) < page_size:
                break
            params["max_rowid"] = rows[-1][0]


# -------------------------------------------------------------------------------


class RunLogDB:
    # FIXME: Rename table to run_log.

    TABLE = sa.Table(
        "run_history",
        METADATA,
        sa.Column("run_id", sa.String(), nullable=False),
        sa.Column("timestamp", sa.Float, nullable=False),
        sa.Column("message", sa.String(), nullable=False),
        sa.Index("idx_run_id", "run_id"),
    )

    def __init__(self, engine):
        self.__engine = engine
        self.__connection = engine.connect().connection
        self.__cache = {}

    def cache(self, run_id: str, timestamp: ora.Time, message: str):
        values = {
            "run_id": run_id,
            "timestamp": timestamp,
            "message": str(message),
        }
        self.__cache.setdefault(run_id, []).append(values)

    def insert(self, run_id: str, timestamp: ora.Time, message: str):
        # sql instead of sqlalchemy for performance
        # the connection commits on success and rolls back on failure
        with self.__connection.connection as con:
            con.execute(
                "INSERT INTO run_history (run_id, timestamp, message) VALUES (?, ?, ?)",
                (run_id, dump_time(timestamp), str(message)),
            )

    def flush(self, run_id):
        """
        Flushes cached run log to the database.
        """
        cache = self.__cache.pop(run_id, ())
        if len(cache) > 0:
            for item in cache:
                item["timestamp"] = dump_time(item["timestamp"])
            with self.__engine.begin() as conn:
                conn.execute(self.TABLE.insert().values(cache))

    def query(self, *, run_id: str):
        where = self.TABLE.c.run_id == run_id

        # Respond with cached values.
        yield from self.__cache.get(run_id, ())

        # Now query the database.
        with self.__engine.begin() as conn:
            rows = list(conn.execute(sa.select([self.TABLE]).where(where)))

        for run_id, timestamp, message in rows:
            yield {
                "run_id": run_id,
                "timestamp": load_time(timestamp),
                "message": message,
            }


# -------------------------------------------------------------------------------


class OutputDB:
    """
    We store even large outputs in the SQLite database, which should generally
    be efficient.  See https://www.sqlite.org/intern-v-extern-blob.html.
    """

    TABLE = sa.Table(
        "output",
        METADATA,
        sa.Column("run_id", sa.String(), nullable=False),
        sa.Column("output_id", sa.String(), nullable=False),
        sa.Column("name", sa.String(), nullable=False),
        sa.Column("content_type", sa.String(), nullable=False),
        sa.Column("length", sa.Integer(), nullable=False),
        sa.Column("compression", sa.String(), nullable=True),
        sa.Column("data", sa.BINARY(), nullable=False),
        sa.PrimaryKeyConstraint("run_id", "output_id"),
    )

    def __init__(self, engine):
        self.__engine = engine
        self.__connection = engine.connect().connection

    def upsert(self, run_id: str, output_id: str, output: Output):
        self.__connection.connection.execute(
            """
            INSERT INTO output (
                run_id,
                output_id,
                name,
                content_type,
                length,
                compression,
                data
            )
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(run_id, output_id)
            DO UPDATE SET
                name            = excluded.name,
                content_type    = excluded.content_type,
                length          = excluded.length,
                compression     = excluded.compression,
                data            = excluded.data
            """,
            (
                run_id,
                output_id,
                output.metadata.name,
                output.metadata.content_type,
                output.metadata.length,
                output.compression,
                output.data,
            ),
        )
        self.__connection.connection.commit()

    def get_metadata(self, run_id):
        """
        Returns all output metadata for run `run_id`.

        :return:
          A mapping from output ID to `OutputMetadata` instances.  If no output
          is stored for `run_id`, returns an empty dict.
        """
        cols = self.TABLE.c
        columns = [cols.output_id, cols.name, cols.content_type, cols.length]
        query = sa.select(*columns).where(cols.run_id == run_id)
        with self.__engine.connect() as conn:
            return {
                r[0]: OutputMetadata(name=r[1], length=r[3], content_type=r[2])
                for r in conn.execute(query)
            }

    def get_output(self, run_id, output_id) -> Output:
        """
        Returns an output.

        :raise LookupError:
          No output for `run_id, output_id`.
        """
        cols = self.TABLE.c
        query = sa.select(
            cols.name,
            cols.length,
            cols.content_type,
            cols.data,
            cols.compression,
        ).where((cols.run_id == run_id) & (cols.output_id == output_id))
        with self.__engine.connect() as conn:
            rows = list(conn.execute(query))
        if len(rows) == 0:
            raise LookupError(f"no output {output_id} for {run_id}")
        else:
            (r,) = rows
            return Output(
                OutputMetadata(r[0], r[1], content_type=r[2]),
                data=r[3],
                compression=r[4],
            )


# -------------------------------------------------------------------------------

# Tables other than "runs" that need to be archived.
RUN_TABLES = (RunLogDB.TABLE, OutputDB.TABLE)
ARCHIVE_TABLES = (*RUN_TABLES, TBL_RUNS)


class SqliteDB:
    """
    A SQLite3 file containing persistent state.
    """

    def __init__(self, engine):
        """
        :param engine:
          SQLAlchemy engine for the SQLite database.
        """
        self.__engine = engine
        self.clock_db = ClockDB(engine)
        self.next_run_id_db = RunIDDB(engine)
        self.job_db = JobDB(engine)
        self.run_db = RunDB(engine)
        self.run_summary_db = RunSummaryDB(engine)
        self.run_log_db = RunLogDB(engine)
        self.output_db = OutputDB(engine)

    @classmethod
    def __get_engine(cls, path, *, timeout=None):
        url = "sqlite://" if path is None else f"sqlite:///{path}"
        connect_args = {}
        if timeout is not None:
            connect_args["timeout"] = timeout

        # Use a static pool-- exactly one persistent connection-- since we are a
        # single-threaded async application, and sqlite doesn't support
        # concurrent access.
        engine = sa.create_engine(
            url,
            poolclass=sa.pool.StaticPool,
            connect_args=connect_args,
        )

        # Adjust defaults, for performance.
        for pragma, value in (
            ("journal_mode", "WAL"),
            ("synchronous", "NORMAL"),
            ("cache_size", "-32768"),  # 32 MB
            ("optimize", "0x10002"),
            ("mmap_size", "2147483648"),  # 2 GB
            ("page_size", "8192"),
        ):
            engine.execute(f"PRAGMA {pragma} = {value}")

        return engine

    @property
    def conn(self):
        """The underlying raw sqlite3 connection"""
        return self.__engine.connect().connection.connection

    def close(self):
        self.__engine.dispose()
        del self.__engine

    @classmethod
    def create(cls, path, *, clock=None):
        """
        Creates a new database.

        :param path:
          The database path, which must not already exist.
        """
        if path is not None:
            path = Path(path).absolute()
            if path.exists():
                raise FileExistsError(path)

        log.info(f"creating database: {path}")
        engine = cls.__get_engine(path)
        log.info("creating tables")
        METADATA.create_all(engine)
        log.info("initializing next run ID")
        RunIDDB.initialize(engine)
        if clock is not None:
            ClockDB(engine).set_time(clock)

    @classmethod
    def open(cls, path, *, timeout=None):
        if path is not None:
            path = Path(path).absolute()
            if not path.exists():
                raise FileNotFoundError(path)

        engine = cls.__get_engine(path, timeout=timeout)
        # FIXME: Check that tables exist.
        return cls(engine)

    def check(self):
        """
        Checks `db` for consistency.
        """
        ok = True

        def error(msg):
            nonlocal ok
            logging.error(msg)
            ok = False

        engine = self.__engine

        # Check run tables for valid run ID (referential integrity).
        for tbl in RUN_TABLES:
            sel = (
                sa.select([tbl.c.run_id])
                .distinct(tbl.c.run_id)
                .select_from(tbl.outerjoin(TBL_RUNS, tbl.c.run_id == TBL_RUNS.c.run_id))
                .where(TBL_RUNS.c.run_id is None)
            )
            log.debug(f"query:\n{sel}")
            res = engine.execute(sel)
            run_ids = [r for (r,) in res]
            if len(run_ids) > 0:
                error(f"unknown run IDs in {tbl}: {itr.join_truncated(8, run_ids)}")

    def get_archive_run_ids(self, *, before, count):
        """
        Determines run IDs eligible for archive.

        :param before:
          Time before which to archive runs.
        :param count:
          Maximum count of runs to archive.
        :return:
          A sequence of run IDs.
        """
        # Only finished runs are eligible for archiving.
        FINISHED_STATES = [s.name for s in State if s.finished]

        with (
            Timer() as timer,
            self.__engine.begin() as tx,
        ):
            res = list(
                tx.execute(
                    sa.select([TBL_RUNS.c.run_id, COL_ROWID])
                    .where(TBL_RUNS.c.timestamp < dump_time(before))
                    .where(TBL_RUNS.c.state.in_(FINISHED_STATES))
                    .limit(count)
                )
            )

        # Make sure rowids and run_ids correspond.
        assert all(rowid == run_number(run_id) for run_id, rowid in res)
        run_ids = [r for r, _ in res]

        log.info(f"obtained {len(run_ids)} runs to archive in {timer.elapsed:.3f} s")
        return run_ids

    def count_archive_run_ids(self, *, before):
        """
        Counts runs eligible for archive.

        :param before:
          Time before which to archive runs.
        :return:
          The number of eligible runs.
        """
        # Only finished runs are eligible for archiving.
        FINISHED_STATES = [s.name for s in State if s.finished]

        with self.__engine.begin() as tx:
            return tx.execute(
                sa.select(sa.func.count())
                .select_from(TBL_RUNS)
                .where(TBL_RUNS.c.timestamp < dump_time(before))
                .where(TBL_RUNS.c.state.in_(FINISHED_STATES))
            ).scalar()

    def archive(self, path, run_ids):
        """
        Archives data for `run_ids` to sqlite archive file `path`.

        :param path:
          Path to archive file.  If the path doesn't exist, creates the archive.
          If the archive exists, appends after first checking that no data
          already is present for any of `run_ids`.
        :param run_ids:
          Sequence of run IDs to archive.
        """
        rowids = [run_number(i) for i in run_ids]

        # Open the archive file, creating if necessary.
        archive_engine = self.__get_engine(path)
        # Create tables if necessary.
        METADATA.create_all(archive_engine, tables=ARCHIVE_TABLES)

        row_counts = {}

        with (
            disposing(archive_engine),
            Timer() as timer,
            self.__engine.begin() as src_tx,
            archive_engine.begin() as archive_tx,
        ):
            log.info(f"archiving {len(run_ids)} runs")

            if len(run_ids) > 0:
                # Process all row-related tables.

                # First, make sure there are no records already in the archive
                # that match the run IDs.
                for table in ARCHIVE_TABLES:
                    res = archive_tx.execute(
                        sa.select([table.c.run_id])
                        .distinct()
                        .select_from(table)
                        .where(table.c.run_id.in_(run_ids))
                    )
                    dup_run_ids = sorted(r for (r,) in res)
                    if len(dup_run_ids) > 0:
                        raise RuntimeError(
                            f"run IDs already in archive {table}: " + " ".join(dup_run_ids)
                        )

                for table in ARCHIVE_TABLES:
                    # Predicate for rows to select.  In the runs table, query
                    # by rowid instead of run_id, for performance.
                    row_pred = (
                        COL_ROWID.in_(rowids) if table is TBL_RUNS else table.c.run_id.in_(run_ids)
                    )

                    # Extract the rows to archive.
                    res = src_tx.execute(sa.select(table).where(row_pred))
                    rows = tuple(res.mappings())

                    # Write the rows to the archive.
                    if len(rows) > 0:
                        res = archive_tx.execute(sa.insert(table), rows)
                        assert res.rowcount == len(rows)

                    # Confirm the number of rows.
                    ((count,),) = archive_tx.execute(
                        sa.select(sa.func.count())
                        .select_from(table)
                        .where(table.c.run_id.in_(run_ids))
                    )
                    assert count == len(rows), f"archive {table} contains {count} rows"

                    # Remove the rows from the source table.
                    res = src_tx.execute(sa.delete(table).where(row_pred))
                    assert res.rowcount == len(rows)

                    # Keep count of how many rows we archived from each table.
                    row_counts[table.name] = len(rows)

                # Clean up any jobs that no longer have associated runs.
                src_tx.execute(
                    """
                    DELETE FROM jobs
                    WHERE job_id IN (
                        SELECT jobs.job_id
                        FROM jobs
                        LEFT OUTER JOIN runs
                        ON runs.job_id = jobs.job_id
                        WHERE runs.run_id IS NULL
                    )
                    """
                )

        log.info(f"archived in {timer.elapsed:.3f} s")
        return row_counts

    def vacuum(self):
        log.info("vacuuming database")
        with Timer() as timer:
            self.__engine.execute("VACUUM")
        log.info(f"vacuumed in {timer.elapsed:.3f} s")
