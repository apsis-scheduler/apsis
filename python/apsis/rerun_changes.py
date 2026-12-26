"""
Rerunning a run with a change to its command.
"""

from collections.abc import Callable
import contextlib
import copy
import re
import shlex

from .exc import SchemaError
from .lib.json import check_schema
from .lib.py import get_cfg
from .program.base import Program
from .runs import Run, RunError, join_args

# the run meta key of what a rerun changed
META_KEY = "rerun_changes"
# the most of an edited command that goes in a run log line
_LOG_LENGTH = 100
# splitting a long word takes seconds and holds up everything else
_MAX_COMMAND_LENGTH = 100_000
# a single quoted string, a double quoted string, or an escaped character
_QUOTED = re.compile(r"""'[^']*'|"(?:\\.|[^"\\])*"|\\.""", re.DOTALL)


def _may_change(cfg: dict, user: str | None) -> bool:
    """Returns whether `user` may rerun runs with changes."""
    users = get_cfg(cfg, "rerun.changes.users", None)
    # a command line override gives a string, which would match part of a name
    return isinstance(users, list) and user in users


def _is_command_on(cfg: dict) -> bool:
    """Returns whether a rerun may edit the command."""
    # only true itself, since a command line override gives a string
    return get_cfg(cfg, "rerun.changes.command", False) is True


def _get_argv(run_id: str, program: Program) -> list[str]:
    """Returns the command list of `program`, which is that of run `run_id`."""
    argv = getattr(program, "argv", None)
    if not isinstance(argv, list) or len(argv) == 0:
        raise RunError(f"{run_id} has no command list")
    return argv


def _join_lines(command: str) -> str:
    """Returns `command` without the line continuations and backslashes shlex would keep."""

    def join(match: re.Match) -> str:
        part = match[0]
        if part == "\\\n":
            return ""
        # a shell drops these backslashes in double quotes too
        if part in {"\\$", "\\`"}:
            return part[1]
        # a double quoted string continues lines too
        if part.startswith('"'):
            return re.sub(r"\\.", join, part, flags=re.DOTALL)
        return part

    return _QUOTED.sub(join, command)


def _split_command(command: object) -> list[str]:
    """Returns the words of `command`, split as a shell would."""
    # shlex reads stdin when given none
    if not isinstance(command, str):
        raise SchemaError("command must be a string")
    if len(command) > _MAX_COMMAND_LENGTH:
        raise RunError(f"command is longer than {_MAX_COMMAND_LENGTH} characters")
    if "\0" in command:
        raise RunError("command has a nul byte")
    try:
        # a lone surrogate can't be passed to a program
        command.encode()
        words = shlex.split(_join_lines(command))
    except ValueError as exc:
        raise RunError(f"can't split command: {exc}") from None
    if len(words) == 0 or words[0] == "":
        raise RunError("command has no program to run")
    return words


def _is_path_part(name: str) -> bool:
    """Returns whether `name` is a printable single part of a path."""
    return name not in {"", ".", ".."} and "/" not in name and name.isprintable()


def _get_env(cfg: dict, run_id: str, word: str, *, edited: bool = False) -> tuple[str, str, str]:
    """Returns the env name in `word`, the path template, and the name pattern."""
    env = get_cfg(cfg, "rerun.changes.env", None) or {}
    template = env.get("path")
    if template is None:
        raise RunError("changing the env isn't configured")
    prefix, suffix = template.split("{env}")
    match = re.fullmatch(re.escape(prefix) + "(.*)" + re.escape(suffix), word, re.DOTALL)
    if match is None or not _is_path_part(match[1]):
        if edited:
            raise RunError(
                f"edited command of {run_id} doesn't start with {template},"
                f" so its env can't be changed: {word}"
            )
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
        command = pop("command", default=None)
        # the env is only optional beside a command
        name = pop("env", default=None) if "command" in changes else pop("env")
    if "command" in changes and not _is_command_on(cfg):
        raise RunError("changing the command isn't configured")
    job_argv = _get_argv(run.run_id, get_program(run))
    record: dict = {"user": user}
    argv = job_argv
    if "command" in changes:
        argv = _split_command(command)
        record["command"] = {"from": job_argv, "to": argv}
    if "env" in changes:
        # the env change replaces the first word, after any edit
        word = argv[0]
        old_name, template, pattern = _get_env(cfg, run.run_id, word, edited="command" in changes)
        if not isinstance(name, str) or not re.fullmatch(pattern, name):
            raise RunError(f"env name {name!r} doesn't match {pattern}")
        if not _is_path_part(name):
            raise RunError(f"env name {name!r} isn't a printable single path part")
        path = template.replace("{env}", name)
        record["env"] = {"from": old_name, "to": name, "from_path": word, "path": path}
    return record


def get_changeable(
    cfg: dict, run: Run, user: str | None, get_program: Callable[[Run], Program]
) -> dict:
    """Returns what `user` may change on a rerun of `run`, by kind of change."""
    if not _may_change(cfg, user):
        return {}
    try:
        argv = _get_argv(run.run_id, get_program(run))
    except RunError:
        return {}
    changeable = {}
    with contextlib.suppress(RunError):
        name, _, pattern = _get_env(cfg, run.run_id, argv[0])
        changeable["env"] = {"current": name, "pattern": pattern}
    if _is_command_on(cfg):
        changeable["command"] = {"current": join_args(argv)}
    return changeable


def describe_changes(changes: dict) -> str:
    """Returns what `changes` do, to end a run log line."""
    parts = []
    if "command" in changes:
        command = join_args(changes["command"]["to"])
        if len(command) > _LOG_LENGTH:
            command = command[:_LOG_LENGTH] + "..."
        # repr keeps newlines out of the log line
        parts.append(f"command {command!r}")
    if "env" in changes:
        env = changes["env"]
        part = f"env {env['to']}"
        # the old name of an edited command can be any length, so leave it out
        if "command" not in changes:
            part += f" instead of {env['from']}"
        parts.append(part)
    return " with " + " and ".join(parts)


def apply_changes(run: Run, changes: dict | None) -> None:
    """Puts `changes`, if any, into the bound program of `run` and records them on it."""
    if changes is not None:
        argv = _get_argv(run.run_id, run.program)
        if "command" in changes:
            # it replaces every word, so the job's command may have changed
            argv = changes["command"]["to"]
        if "env" in changes:
            word, *rest = argv
            env = changes["env"]
            if word != env["from_path"]:
                raise RunError(
                    f"job command of {run.run_id} changed, "
                    f"it starts with {word} not {env['from_path']}"
                )
            argv = [env["path"], *rest]
        # a program may bind to itself, so change a copy
        program = copy.copy(run.program)
        program.argv = argv
        run.program = program
        run.meta[META_KEY] = changes
