"""
Rerunning a run with a change to its command.
"""

from collections.abc import Callable
import copy
import re

from .exc import SchemaError
from .lib.json import check_schema
from .lib.py import get_cfg
from .program.base import Program
from .runs import Run, RunError

# the run meta key of what a rerun changed
META_KEY = "rerun_changes"


def _may_change(cfg: dict, user: str | None) -> bool:
    """Returns whether `user` may rerun runs with changes."""
    users = get_cfg(cfg, "rerun.changes.users", None)
    # a command line override gives a string, which would match part of a name
    return isinstance(users, list) and user in users


def _get_argv(run_id: str, program: Program) -> list[str]:
    """Returns the command list of `program`, which is that of run `run_id`."""
    argv = getattr(program, "argv", None)
    if not isinstance(argv, list) or len(argv) == 0:
        raise RunError(f"{run_id} has no command list")
    return argv


def _is_path_part(name: str) -> bool:
    """Returns whether `name` is a single part of a path."""
    return name not in {"", ".", ".."} and "/" not in name


def _get_env(cfg: dict, run_id: str, word: str) -> tuple[str, str, str]:
    """Returns the env name in `word`, the path template, and the name pattern."""
    env = get_cfg(cfg, "rerun.changes.env", None) or {}
    template = env.get("path")
    if template is None:
        raise RunError("changing the env isn't configured")
    prefix, suffix = template.split("{env}")
    match = re.fullmatch(re.escape(prefix) + "(.*)" + re.escape(suffix), word, re.DOTALL)
    if match is None or not _is_path_part(match[1]):
        raise RunError(f"command of {run_id} doesn't start with {template}: {word}")
    return match[1], template, env["pattern"]


def check_changes(
    cfg: dict,
    run: Run,
    changes: object,
    user: str | None,
    get_program: Callable[[Run], Program],
) -> dict:
    """Returns the record of the `changes` that `user` requests for a rerun of `run`."""
    if not _may_change(cfg, user):
        raise PermissionError("not allowed to rerun with changes")
    if not isinstance(changes, dict):
        raise SchemaError("changes must be an object")
    with check_schema(changes) as pop:
        name = pop("env")
    word = _get_argv(run.run_id, get_program(run))[0]
    old_name, template, pattern = _get_env(cfg, run.run_id, word)
    if not isinstance(name, str) or not re.fullmatch(pattern, name):
        raise RunError(f"env name {name!r} doesn't match {pattern}")
    if not _is_path_part(name):
        raise RunError(f"env name {name!r} isn't a single path part")
    if not name.isprintable():
        raise RunError(f"env name {name!r} isn't printable")
    path = template.replace("{env}", name)
    env = {"from": old_name, "to": name, "from_path": word, "path": path}
    return {"user": user, "env": env}


def get_changeable(
    cfg: dict, run: Run, user: str | None, get_program: Callable[[Run], Program]
) -> dict:
    """Returns what `user` may change on a rerun of `run`, by kind of change."""
    if not _may_change(cfg, user):
        return {}
    try:
        word = _get_argv(run.run_id, get_program(run))[0]
        name, _, pattern = _get_env(cfg, run.run_id, word)
    except RunError:
        return {}
    return {"env": {"current": name, "pattern": pattern}}


def describe_changes(changes: dict) -> str:
    """Returns what `changes` do, to end a run log line."""
    env = changes["env"]
    # the old name is from the job, which may break the log line
    old = env["from"] if env["from"].isprintable() else repr(env["from"])
    return f" with env {env['to']} instead of {old}"


def apply_changes(run: Run, changes: dict | None) -> None:
    """Puts `changes`, if any, into the bound program of `run` and records them on it."""
    if changes is not None:
        word, *rest = _get_argv(run.run_id, run.program)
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
