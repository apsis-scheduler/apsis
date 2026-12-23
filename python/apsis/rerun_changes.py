"""
Rerunning a run with a change to its command.
"""

import copy
import re

from .exc import SchemaError
from .lib.json import check_schema
from .lib.py import get_cfg
from .runs import Run, RunError

# the run meta key of what a rerun changed
META_KEY = "rerun_changes"


def _may_change(cfg: dict, user: str | None) -> bool:
    """Returns whether `user` may rerun runs with changes."""
    users = get_cfg(cfg, "rerun.changes.users", None)
    # a command line override gives a string, which would match part of a name
    return isinstance(users, list) and user in users


def _get_argv(run: Run) -> list[str]:
    """Returns the command list of the program of `run`."""
    argv = getattr(run.program, "argv", None)
    if not isinstance(argv, list) or len(argv) == 0:
        raise RunError(f"{run.run_id} has no command list")
    return argv


def _is_path_part(name: str) -> bool:
    """Returns whether `name` is a single part of a path."""
    return name not in {"", ".", ".."} and "/" not in name


def _get_env(cfg: dict, run: Run) -> tuple[str, str, str]:
    """Returns the env name in the command of `run`, the path template, and the name pattern."""
    env = get_cfg(cfg, "rerun.changes.env", None) or {}
    template = env.get("path")
    if template is None:
        raise RunError("changing the env isn't configured")
    word = _get_argv(run)[0]
    prefix, suffix = template.split("{env}")
    match = re.fullmatch(re.escape(prefix) + "(.*)" + re.escape(suffix), word, re.DOTALL)
    if match is None or not _is_path_part(match[1]):
        raise RunError(f"command of {run.run_id} doesn't start with {template}: {word}")
    return match[1], template, env["pattern"]


def check_changes(cfg: dict, run: Run, changes: object, user: str | None) -> dict:
    """Returns the record of the `changes` that `user` requests for a rerun of `run`."""
    if not _may_change(cfg, user):
        raise PermissionError("not allowed to rerun with changes")
    if not isinstance(changes, dict):
        raise SchemaError("changes must be an object")
    with check_schema(changes) as pop:
        name = pop("env")
    old_name, template, pattern = _get_env(cfg, run)
    if not isinstance(name, str) or not re.fullmatch(pattern, name):
        raise RunError(f"env name {name!r} doesn't match {pattern}")
    if not _is_path_part(name):
        raise RunError(f"env name {name!r} isn't a single path part")
    old_path = _get_argv(run)[0]
    record = run.meta.get(META_KEY)
    # if this run was itself changed, keep the word that change replaced
    if record is not None:
        old_path = record["env"]["from_path"]
    path = template.replace("{env}", name)
    env = {"from": old_name, "to": name, "from_path": old_path, "path": path}
    return {"user": user, "env": env}


def get_changeable(cfg: dict, run: Run, user: str | None) -> dict:
    """Returns what `user` may change on a rerun of `run`, by kind of change."""
    if not _may_change(cfg, user):
        return {}
    try:
        name, _, pattern = _get_env(cfg, run)
    except RunError:
        return {}
    return {"env": {"current": name, "pattern": pattern}}


def apply_changes(run: Run, changes: dict | None) -> None:
    """Puts `changes`, if any, into the bound program of `run` and records them on it."""
    if changes is not None:
        word, *rest = _get_argv(run)
        env = changes["env"]
        if word != env["from_path"]:
            raise RunError(
                f"job command of {run.run_id} changed, it starts with {word} not {env['from_path']}"
            )
        # a program may bind to itself, so change a copy
        program = copy.copy(run.program)
        program.argv = [env["path"], *rest]
        run.program = program
        run.meta[META_KEY] = changes
