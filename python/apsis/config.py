import logging
import math
from pathlib import Path
import re
import warnings
from ruamel.yaml import YAML

from .lib.json import to_array
from .lib.parse import nparse_duration
from .lib.py import get_cfg, set_cfg
from .lib.sys import to_signal

log = logging.getLogger(__name__)

RERUN_VALUES = ("always", "not-succeeded", "never")
RERUN_JOB_DEFAULT = "not-succeeded"
# seconds before and after the root run that the downstream tree looks at
RERUN_WINDOW_BEFORE = 3 * 86400
RERUN_WINDOW_AFTER = 7 * 86400
# most downstream instances in the tree
RERUN_MAX_RUNS = 500

# -------------------------------------------------------------------------------


def normalize_path(path, base_path: Path):
    path = Path(path)
    if not path.is_absolute():
        path = base_path / path
    return path


def check(cfg, base_path: Path):
    def _check_duration(path):
        duration_str = get_cfg(cfg, path, None)
        duration = nparse_duration(duration_str)
        if duration is not None:
            if duration <= 0:
                raise ValueError(f"{path} has negative duration: {duration_str}")
            set_cfg(cfg, path, duration)

    def _check_signal(path):
        signal = get_cfg(cfg, path, None)
        if signal is not None:
            to_signal(signal)

    job_dir = normalize_path(cfg.get("job_dir", "jobs"), base_path)
    if not job_dir.exists():
        log.error(f"missing job directory: {job_dir}")
    cfg["job_dir"] = job_dir

    db_cfg = cfg.setdefault("database", {})
    # Backward compatibility: just the DB path.
    if isinstance(db_cfg, str):
        cfg["database"] = db_cfg = {"path": db_cfg}
    db_path = normalize_path(db_cfg.get("path", "apsis.db"), base_path)
    if not db_path.exists():
        log.error(f"missing database: {db_path}")
    db_cfg["path"] = db_path
    _check_duration("database.timeout")

    cfg["actions"] = to_array(cfg.get("action", []))

    adhoc_enabled = get_cfg(cfg, "adhoc.enabled", False)
    if not isinstance(adhoc_enabled, bool):
        raise ValueError("adhoc.enabled must be a boolean")
    set_cfg(cfg, "adhoc.enabled", adhoc_enabled)

    proxy_auth_enabled = get_cfg(cfg, "proxy_auth.enabled", False)
    if not isinstance(proxy_auth_enabled, bool):
        raise ValueError("proxy_auth.enabled must be a boolean")
    set_cfg(cfg, "proxy_auth.enabled", proxy_auth_enabled)

    rerun_default = get_cfg(cfg, "rerun.job_default", RERUN_JOB_DEFAULT)
    if rerun_default not in RERUN_VALUES:
        raise ValueError(f"rerun.job_default must be one of {', '.join(RERUN_VALUES)}")
    set_cfg(cfg, "rerun.job_default", rerun_default)
    _check_duration("rerun.downstream.window_before")
    _check_duration("rerun.downstream.window_after")
    for path, default in (
        ("rerun.downstream.window_before", RERUN_WINDOW_BEFORE),
        ("rerun.downstream.window_after", RERUN_WINDOW_AFTER),
    ):
        duration = get_cfg(cfg, path, default)
        if duration is None:
            set_cfg(cfg, path, default)
        elif not math.isfinite(duration):
            raise ValueError(f"{path} must be finite: {duration}")
    max_runs = get_cfg(cfg, "rerun.downstream.max_runs", RERUN_MAX_RUNS)
    if not isinstance(max_runs, int) or isinstance(max_runs, bool) or max_runs < 1:
        raise ValueError("rerun.downstream.max_runs must be a positive integer")

    changes = get_cfg(cfg, "rerun.changes", None) or {}
    if not isinstance(changes, dict):
        raise ValueError("rerun.changes must be a mapping")
    set_cfg(cfg, "rerun.changes", changes)
    users = changes.get("users")
    if users is not None and not (
        isinstance(users, list) and all(isinstance(u, str) for u in users)
    ):
        raise ValueError("rerun.changes.users must be a list of strings")
    if not isinstance(changes.get("command"), bool | None):
        raise ValueError("rerun.changes.command must be a boolean")
    env = changes.get("env") or {}
    if not isinstance(env, dict):
        raise ValueError("rerun.changes.env must be a mapping")
    env_path, env_pattern = env.get("path"), env.get("pattern")
    if (env_path is None) != (env_pattern is None):
        raise ValueError("rerun.changes.env needs both path and pattern or neither")
    if env_pattern is not None:
        if not (isinstance(env_path, str) and env_path.count("{env}") == 1):
            raise ValueError("rerun.changes.env.path must be a string with one {env}")
        try:
            re.compile(env_pattern)
        except (TypeError, re.error) as exc:
            raise ValueError(f"rerun.changes.env.pattern doesn't compile: {exc}") from exc

    _check_duration("waiting.max_time")
    _check_duration("procstar.agent.connection.start_timeout")
    _check_duration("procstar.agent.connection.reconnect_timeout")
    _check_duration("procstar.agent.run.update_interval")
    _check_duration("procstar.agent.run.output_interval")
    _check_duration("program.timeout.duration")
    _check_signal("program.timeout.signal")

    # Validate procstar.agent.ecs config if present
    ecs_cfg = get_cfg(cfg, "procstar.agent.ecs", None)
    if ecs_cfg is not None:
        required_ecs_keys = [
            "cluster_name",
            "container_name",
            "default_task_definition",
            "region",
            "aws_account_id",
            "ebs_volume_role",
            "log_group",
            "log_stream_prefix",
            "default_mem_gb",
            "default_vcpu",
            "default_disk_gb",
        ]
        missing_keys = [key for key in required_ecs_keys if ecs_cfg.get(key) is None]
        if missing_keys:
            raise ValueError(
                f"procstar.agent.ecs config is missing required keys: {', '.join(missing_keys)}"
            )
        zones = ecs_cfg.get("availability_zones")
        if zones is not None and (
            not isinstance(zones, (list, tuple))
            or len(zones) == 0
            or not all(isinstance(z, str) for z in zones)
        ):
            raise ValueError("procstar.agent.ecs.availability_zones must be a list of strings")

    # runs_lookback → runs.lookback
    try:
        lookback = cfg["runs_lookback"]
    except KeyError:
        pass
    else:
        warnings.warn("config runs_lookback → runs.lookback", DeprecationWarning)
        cfg.setdefault("runs", {}).setdefault("lookback", lookback)

    return cfg


def load(path):
    """
    Loads configuration from `path`.

    If path is none, uses default configuration, based in the CWD.
    """
    if path is None:
        return check({}, Path.cwd())
    else:
        path = Path(path)
        with open(path) as file:
            cfg = YAML().load(file)
            if cfg is None:
                # Empty config.
                cfg = {}
        return check(cfg, path.parent.absolute())
