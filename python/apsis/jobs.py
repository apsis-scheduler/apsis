import aiofiles
import asyncio
from collections import defaultdict
from collections.abc import Hashable
from dataclasses import dataclass
import functools
import logging
import math
import os
from pathlib import Path
import random
import re
import string
import yaml
from ruamel.yaml import YAML

from .actions import Action
from .actions.schedule import successor_from_jso
from .cond import Condition
from .cond.dependency import Dependency
from .config import RERUN_JOB_DEFAULT, RERUN_VALUES
from .exc import JobError, JobsDirErrors, SchemaError
from .lib import itr
from .lib.json import to_array, to_narray, check_schema
from .lib.parse import parse_duration
from .lib.py import tupleize, format_ctor, get_cfg
from .program import Program, NoOpProgram
from .runs import BIND_ARGS, eval_enabled, is_template, template_expand
from .schedule import schedule_to_jso, schedule_from_jso

log = logging.getLogger(__name__)

# Literal API path suffix for a job's run history.
JOB_RUNS_SUFFIX = "/runs"

RETRY_MAX_COUNT = 5
RETRY_MAX_DELAY = 300

# -------------------------------------------------------------------------------


@dataclass(frozen=True)
class Retry:
    """Reruns a failed run up to `count` times, `delay` seconds after each failure."""

    count: int
    delay: float

    def to_jso(self) -> dict:
        return {"count": self.count, "delay": self.delay}

    @classmethod
    def from_jso(cls, jso: dict) -> "Retry":
        with check_schema(jso) as pop:
            count = pop("count")
            delay = pop("delay", parse_duration, default=0)
        if type(count) is not int or not 1 <= count <= RETRY_MAX_COUNT:
            raise SchemaError(f"retry count must be a whole number from 1 to {RETRY_MAX_COUNT}")
        if delay < 0:
            raise SchemaError("retry delay can't be negative")
        if not math.isfinite(delay) or delay > RETRY_MAX_DELAY:
            raise SchemaError(f"retry delay can't be more than {RETRY_MAX_DELAY} seconds")
        return cls(count, delay)


class Job:
    def __init__(
        self,
        job_id,
        params=[],
        schedules=[],
        program=NoOpProgram(),
        conds=[],
        actions=[],
        *,
        meta={},
        ad_hoc=False,
        retry=None,
        rerun=None,
    ):
        """
        :param schedules:
          A sequence of `Schedule, args` pairs, where `args` is an arguments
          dict.
        :param ad_hoc:
          True if this is an ad hoc job.
        :param meta:
          Dict of metadata.  Must be JSON-serializable.
        :param retry:
          `Retry` policy for failed runs, or none for no retries.
        :param rerun:
          How runs may be rerun in bulk, one of `RERUN_VALUES`, or none for the
          instance default.
        """
        self.job_id = None if job_id is None else str(job_id)
        self.params = frozenset(str(p) for p in tupleize(params))
        self.schedules = tupleize(schedules)
        self.program = program
        self.conds = tupleize(conds)
        self.actions = actions
        self.meta = meta
        self.ad_hoc = bool(ad_hoc)
        self.retry = retry
        self.rerun = rerun

    def get_rerun(self, cfg: dict) -> str:
        """Returns how runs of this job may be rerun in bulk."""
        if self.rerun is None:
            return get_cfg(cfg, "rerun.job_default", RERUN_JOB_DEFAULT)
        return self.rerun

    def __repr__(self):
        return format_ctor(
            self,
            self.job_id,
            tuple(self.params),
            schedules=self.schedules,
            program=self.program,
            conds=self.conds,
            actions=self.actions,
            meta=self.meta,
            ad_hoc=self.ad_hoc,
            retry=self.retry,
            rerun=self.rerun,
        )

    def __eq__(self, other):
        return (
            not self.ad_hoc
            and not other.ad_hoc
            and other.params == self.params
            and other.schedules == self.schedules
            and other.program == self.program
            and other.conds == self.conds
            and other.actions == self.actions
            and other.meta == self.meta
            and other.retry == self.retry
            and other.rerun == self.rerun
        )

    def to_jso(self):
        jso = {
            "job_id": self.job_id,
            "params": list(sorted(self.params)),
            "schedule": [schedule_to_jso(s) for s in self.schedules],
            "program": self.program.to_jso(),
            "condition": [c.to_jso() for c in self.conds],
            "action": [a.to_jso() for a in self.actions],
            "metadata": self.meta,
            "ad_hoc": self.ad_hoc,
        }
        if self.retry is not None:
            jso["retry"] = self.retry.to_jso()
        if self.rerun is not None:
            jso["rerun"] = self.rerun
        return jso

    @classmethod
    def from_jso(cls, jso, job_id):
        with check_schema(jso) as pop:
            assert pop("job_id", default=job_id) == job_id, f"JSON job_id mismatch {job_id}"

            params = pop("params", default=[])
            params = [params] if isinstance(params, str) else params

            schedules = pop("schedule", to_narray, default=())
            schedules = [schedule_from_jso(s) for s in schedules]

            program = pop("program", Program.from_jso)

            conds = pop("condition", to_array, default=[])
            conds = [Condition.from_jso(c) for c in conds]

            acts = pop("action", to_array, default=[])
            acts = [Action.from_jso(a) for a in acts]

            # Successors are syntactic sugar for actions.
            sucs = pop("successors", to_array, default=[])
            acts.extend([successor_from_jso(s) for s in sucs])

            metadata = pop("metadata", default={})
            metadata["labels"] = [str(l) for l in tupleize(metadata.get("labels", []))]

            ad_hoc = pop("ad_hoc", bool, default=False)

            retry = pop("retry", default=None)
            retry = None if retry is None else Retry.from_jso(retry)

            rerun = pop("rerun", default=None)
            if rerun is not None and rerun not in RERUN_VALUES:
                raise SchemaError(f"rerun must be one of {', '.join(RERUN_VALUES)}")

        return cls(
            job_id,
            params,
            schedules,
            program,
            conds=conds,
            actions=acts,
            meta=metadata,
            ad_hoc=ad_hoc,
            retry=retry,
            rerun=rerun,
        )


# -------------------------------------------------------------------------------


def job_to_jso(job):
    """
    :deprecated:
      Use `Job.to_jso()`.
    """
    return job.to_jso()


def jso_to_job(jso, job_id):
    """
    :deprecated:
      Use `Job.from_jso()`.
    """
    return Job.from_jso(jso, job_id)


def dump_yaml(file, job):
    YAML().dump(job_to_jso(job), file)


class DuplicateKeyError(Exception):
    """A YAML mapping contains a duplicate key."""


class _DupCheckSafeLoader(yaml.CSafeLoader):
    """
    Fast libyaml loader that matches ruamel: it rejects duplicate keys and
    resolves scalars per the YAML 1.2 core schema (plus timestamps, which ruamel
    also resolves), whereas PyYAML defaults to YAML 1.1 (e.g. `12:00:00` -> int,
    `NO` -> bool).

    Constructors and resolvers are wired up in `_build_yaml_loader`.
    """

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._flattened_mappings = set()

    def flatten_mapping(self, node):
        # Merges recurse through here; aliases may revisit already expanded nodes.
        if node in self._flattened_mappings:
            return
        self._flattened_mappings.add(node)

        # Detect duplicates among the explicit keys before expanding `<<`
        # merges, so an explicit key that overrides a merged one isn't itself
        # flagged as a duplicate.
        seen = set()
        seen_merge = False
        for key_node, value_node in node.value:
            if key_node.tag == "tag:yaml.org,2002:merge":
                if seen_merge:
                    raise DuplicateKeyError('found duplicate merge key "<<"')
                seen_merge = True
                continue
            key = self.construct_object(key_node)
            if not isinstance(key, Hashable):
                raise yaml.constructor.ConstructorError(
                    "while constructing a mapping",
                    node.start_mark,
                    "found unhashable key",
                    key_node.start_mark,
                )
            if key in seen:
                raise DuplicateKeyError(
                    f'found duplicate key "{key}" with value "{value_node.value}"'
                )
            seen.add(key)
        super().flatten_mapping(node)

    def construct_mapping(self, node, deep=False):
        self.flatten_mapping(node)
        return {
            self.construct_object(k, deep=deep): self.construct_object(v, deep=deep)
            for k, v in node.value
        }

    def construct_int(self, node):
        # YAML 1.2 treats a leading zero as decimal and `0x`/`0o` as hex/octal;
        # PyYAML's inherited constructor would read a leading zero as octal.
        # Underscores are digit-group separators (`1_000`), like ruamel.
        value = self.construct_scalar(node)
        try:
            sign = -1 if value.startswith("-") else 1
            digits = value[1:] if value[0] in "+-" else value
            base = (
                16
                if digits[:2] in ("0x", "0X")
                else 8
                if digits[:2] in ("0o", "0O")
                else 2
                if digits[:2] in ("0b", "0B")
                else 10
            )
            return sign * int(digits.replace("_", ""), base)
        except (IndexError, ValueError) as exc:
            raise yaml.constructor.ConstructorError(
                "while constructing an int", node.start_mark, str(exc), node.start_mark
            ) from exc


def _build_yaml_loader():
    """
    Build the job-file YAML loader: `_DupCheckSafeLoader` with its constructors
    registered and PyYAML's YAML 1.1 scalar resolvers replaced by the YAML 1.2
    core schema.  Each resolver is (tag, pattern, first-characters), where the
    last is a PyYAML lookup hint listing the chars a match may start with.
    """
    resolvers = (
        ("tag:yaml.org,2002:bool", r"^(?:true|True|TRUE|false|False|FALSE)$", "tTfF"),
        (
            "tag:yaml.org,2002:int",
            r"^[-+]?(?:[0-9][0-9_]*|0b[01_]+|0o[0-7_]+|0x[0-9a-fA-F_]+)$",
            "-+0123456789",
        ),
        (
            "tag:yaml.org,2002:float",
            r"^(?:[-+]?(?:\.[0-9][0-9_]*|[0-9][0-9_]*(?:\.[0-9_]*)?)(?:[eE][-+]?[0-9]+)?"
            r"|[-+]?\.(?:inf|Inf|INF)|\.(?:nan|NaN|NAN))$",
            "-+0123456789.",
        ),
        # "" matches an empty scalar (`key:`) so it resolves to null, not "".
        ("tag:yaml.org,2002:null", r"^(?:~|null|Null|NULL|)$", ["~", "n", "N", ""]),
        ("tag:yaml.org,2002:merge", r"^(?:<<)$", "<"),
    )

    loader = _DupCheckSafeLoader
    loader.add_constructor("tag:yaml.org,2002:map", loader.construct_mapping)
    loader.add_constructor("tag:yaml.org,2002:int", loader.construct_int)
    loader.yaml_implicit_resolvers = {}
    for tag, pattern, first in resolvers:
        loader.add_implicit_resolver(tag, re.compile(pattern), list(first))

    ts = "tag:yaml.org,2002:timestamp"
    ts_re = next(
        rx
        for chars in yaml.SafeLoader.yaml_implicit_resolvers.values()
        for tag, rx in chars
        if tag == ts
    )
    loader.add_implicit_resolver(ts, ts_re, list("0123456789"))
    loader.add_constructor(ts, loader.construct_yaml_timestamp)
    return loader


DupCheckSafeLoader = _build_yaml_loader()


def list_yaml_files(dir_path):
    dir_path = Path(dir_path)
    for root, dirs, files in os.walk(dir_path):
        # Don't go into hidden dirs (e.g. `.git`)
        dirs[:] = [d for d in dirs if not d.startswith(".")]
        root = Path(root)
        paths = (root / n for n in files if not n.startswith("."))
        paths = (p for p in paths if p.suffix == ".yaml")
        for path in paths:
            job_id = str(path.with_suffix("").relative_to(dir_path))
            yield path, job_id


# -------------------------------------------------------------------------------

# FIXME: Use mapping API for jobs.


class InMemoryJobs:
    """
    In-memory set of jobs.  Used for testing.
    """

    def __init__(self, jobs):
        self.__jobs = {j.job_id: j for j in jobs}

    def get_job(self, job_id) -> Job:
        try:
            return self.__jobs[job_id]
        except KeyError:
            raise LookupError(f"no job {job_id}")

    def get_jobs(self, *, ad_hoc=None):
        jobs = self.__jobs.values()
        if ad_hoc is not None:
            jobs = (j for j in jobs if j.ad_hoc == ad_hoc)
        return jobs


class JobsDir:
    def __init__(self, path, jobs):
        self.__path = path
        self.__jobs = jobs

    def __repr__(self):
        return format_ctor(self, str(self.__path))

    @property
    def path(self):
        return self.__path

    def get_job(self, job_id) -> Job:
        """
        :raise LookupError:
          Can't find `job_id`.
        """
        try:
            return self.__jobs[job_id]
        except KeyError:
            raise LookupError(f"no job {job_id}")

    def get_jobs(self, *, ad_hoc=None):
        jobs = self.__jobs.values()
        if ad_hoc is not None:
            jobs = (j for j in jobs if j.ad_hoc == ad_hoc)
        return jobs


JOB_LOAD_BATCH_SIZE = 16


async def load_jobs_dir(path, yaml_loader=DupCheckSafeLoader):
    """
    Attempts to loads jobs from a jobs dir.

    :param yaml_loader:
      The PyYAML loader class used to parse each job file.  Defaults to
      `DupCheckSafeLoader` (libyaml-backed, fast, rejects duplicate keys).
    :return:
      The successfully loaded `JobsDir`.
    :raise NotADirectoryError:
      `path` is not a directory.
    :raise JobsDirErrors:
      One or more errors while loading jobs.  The exception's `errors` attribute
      contains the errors; each has a `job_id` attribute.
    """
    from .check import check_job

    jobs_path = Path(path)
    if not jobs_path.is_dir():
        raise NotADirectoryError(f"not a directory: {jobs_path}")

    jobs = {}
    errors = []

    async def load_job(path, job_id):
        log.debug(f"loading: {path}")
        try:
            async with aiofiles.open(path, mode="r") as file:
                content = await file.read()

            def _parse():
                job_jso = yaml.load(content, Loader=yaml_loader)
                return Job.from_jso(job_jso, job_id)

            job = await asyncio.to_thread(_parse)
            return job_id, job, None
        except (DuplicateKeyError, yaml.YAMLError) as exc:
            schema_err = SchemaError(str(exc))
            schema_err.job_id = job_id
            return job_id, None, schema_err
        except SchemaError as exc:
            log.debug(f"error: {path}: {exc}", exc_info=True)
            exc.job_id = job_id
            return job_id, None, exc

    for chunk in itr.chunks(list_yaml_files(jobs_path), JOB_LOAD_BATCH_SIZE):
        for job_id, job, exc in await asyncio.gather(
            *(load_job(path, job_id) for path, job_id in chunk)
        ):
            if job is not None:
                jobs[job_id] = job
            if exc is not None:
                errors.append(exc)

    jobs_dir = JobsDir(jobs_path, jobs)

    for job in jobs_dir.get_jobs():
        log.info(f"checking: {job.job_id}")
        for err in check_job(jobs_dir, job):
            errors.append(JobError(job.job_id, str(err)))
        # be nice to the event loop
        await asyncio.sleep(0)

    if len(errors) > 0:
        raise JobsDirErrors(f"errors loading jobs in {jobs_path}", errors)

    return jobs_dir


def dump_job(jobs_dir_path, job):
    path = (jobs_dir_path / job.job_id).with_suffix(".yaml")
    with path.open("w") as file:
        dump_yaml(file, job)


# -------------------------------------------------------------------------------

# FIXME: This feels so awkward.  Is there a better design?


def _maybe_enabled(enabled: bool | str | None, bind_args: dict[str, object]) -> bool:
    """
    Returns false if `enabled` is false with `bind_args`, or true if it needs
    an arg only a run has.
    """
    try:
        return eval_enabled(enabled, bind_args)
    except NameError:
        return True


class Jobs:
    """
    Combines a job dir and a job DB.
    """

    def __init__(self, jobs_dir, job_db):
        self.__jobs_dir = jobs_dir
        self.__job_db = job_db

    def get_job(self, job_id) -> Job:
        try:
            return self.__jobs_dir.get_job(job_id)
        except LookupError:
            try:
                return self.__job_db.get(job_id)
            except LookupError:
                raise LookupError(f"unknown job ID: {job_id}") from None

    __getitem__ = get_job

    @functools.cached_property
    def __dependents(self) -> dict[str, set[str]]:
        dependents = defaultdict(set)
        for job in self.__jobs_dir.get_jobs():
            for cond in job.conds:
                if not isinstance(cond, Dependency) or cond.enabled is False:
                    continue
                if not is_template(cond.job_id):
                    dependents[cond.job_id].add(job.job_id)
                    continue
                for sched in job.schedules:
                    # runs get schedule args as strings
                    args = {k: str(v) for k, v in sched.args.items()}
                    bind_args = {**BIND_ARGS, "job_id": job.job_id, **args}
                    try:
                        if _maybe_enabled(cond.enabled, bind_args):
                            dependents[template_expand(cond.job_id, bind_args)].add(job.job_id)
                    except NameError:
                        # the template needs an arg only a run has like date
                        pass
                    except Exception as exc:
                        log.warning(f"skipping dependency {cond.job_id} of {job.job_id}: {exc}")
        return dependents

    def get_dependents(self, job_id: str) -> frozenset[str]:
        """
        Returns IDs of jobs in the jobs dir with a dependency on `job_id`.

        A templated dependency job ID counts if it expands to `job_id` with
        the args of one of the job's schedules, and disabled dependencies and
        ones whose templates fail to expand are left out.
        """
        return frozenset(self.__dependents.get(job_id, ()))

    def get_jobs(self, *, ad_hoc=None):
        """
        :param ad_hoc:
          If true, return ad hoc jobs only; if false, return normal jobs only;
          if none, return all jobs.
        """
        if ad_hoc is None or not ad_hoc:
            yield from self.__jobs_dir.get_jobs()
        # FIXME: Yield only job ids we haven't seen.
        yield from self.__job_db.query(ad_hoc=ad_hoc)

    def __get_job_id(self):
        # FIXME: Something better.
        return "adhoc-" + "".join(random.choice(string.ascii_letters) for _ in range(12))

    def add(self, job):
        assert job.job_id is None
        job.job_id = self.__get_job_id()

        self.__job_db.insert(job)


def diff_jobs_dirs(jobs_dir0, jobs_dir1):
    """
    Finds differences between job dirs.

    :return:
      Job IDs that have been removed, job IDs that have been added, and job IDs
      that have changed.
    """
    jobs0 = {j.job_id: j for j in jobs_dir0.get_jobs(ad_hoc=False)}
    jobs1 = {j.job_id: j for j in jobs_dir1.get_jobs(ad_hoc=False)}
    job_ids0 = frozenset(jobs0)
    job_ids1 = frozenset(jobs1)
    ids = job_ids0 & job_ids1
    return (
        job_ids0 - job_ids1,
        job_ids1 - job_ids0,
        frozenset(i for i in ids if jobs1[i] != jobs0[i]),
    )
