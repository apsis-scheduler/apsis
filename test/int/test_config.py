from pathlib import Path
import pytest

from ruamel.yaml.constructor import DuplicateKeyError
import apsis.config
from apsis.jobs import Job


@pytest.mark.parametrize(
    "config, enabled",
    [("{}", False), ("adhoc: {enabled: false}", False), ("adhoc: {enabled: true}", True)],
)
def test_adhoc_config(tmp_path: Path, config: str, enabled: bool) -> None:
    path = tmp_path / "config.yaml"
    path.write_text(config)
    assert apsis.config.load(path)["adhoc"]["enabled"] is enabled


@pytest.mark.parametrize("name", ["adhoc", "proxy_auth"])
@pytest.mark.parametrize("value", ['"false"', "0", "null", "[]", "{}"])
def test_invalid_enabled_config(tmp_path: Path, name: str, value: str) -> None:
    path = tmp_path / "config.yaml"
    path.write_text(f"{name}:\n  enabled: {value}\n")
    with pytest.raises(ValueError, match=f"{name}.enabled must be a boolean"):
        apsis.config.load(path)


@pytest.mark.parametrize(
    "config, rerun",
    [("{}", "not-succeeded"), ("rerun: {job_default: never}", "never")],
)
def test_rerun_config(tmp_path: Path, config: str, rerun: str) -> None:
    path = tmp_path / "config.yaml"
    path.write_text(config)
    assert Job("job").get_rerun(apsis.config.load(path)) == rerun


def test_invalid_rerun_config(tmp_path: Path) -> None:
    path = tmp_path / "config.yaml"
    path.write_text("rerun: {job_default: sometimes}")
    match = "rerun.job_default must be one of always, not-succeeded, never"
    with pytest.raises(ValueError, match=match):
        apsis.config.load(path)


def test_rerun_downstream_config(tmp_path: Path) -> None:
    path = tmp_path / "config.yaml"
    path.write_text("rerun: {downstream: {window_before: 1h, window_after: 2 days, max_runs: 10}}")
    assert apsis.config.load(path)["rerun"]["downstream"] == {
        "window_before": 3600,
        "window_after": 172800,
        "max_runs": 10,
    }


@pytest.mark.parametrize("key, days", [("window_before", 3), ("window_after", 7)])
def test_null_rerun_downstream_window(tmp_path: Path, key: str, days: int) -> None:
    path = tmp_path / "config.yaml"
    path.write_text(f"rerun: {{downstream: {{{key}: null}}}}")
    assert apsis.config.load(path)["rerun"]["downstream"][key] == days * 86400


@pytest.mark.parametrize(
    "key, value, match",
    [
        ("window_before", "-1h", "rerun.downstream.window_before has negative duration"),
        ("window_before", "inf", "rerun.downstream.window_before must be finite"),
        ("window_after", "soon", "can't parse as duration: soon"),
        ("window_after", "inf", "rerun.downstream.window_after must be finite"),
        ("max_runs", "0", "rerun.downstream.max_runs must be a positive integer"),
        ("max_runs", "many", "rerun.downstream.max_runs must be a positive integer"),
        ("max_runs", "true", "rerun.downstream.max_runs must be a positive integer"),
    ],
)
def test_invalid_rerun_downstream_config(tmp_path: Path, key: str, value: str, match: str) -> None:
    path = tmp_path / "config.yaml"
    path.write_text(f"rerun: {{downstream: {{{key}: {value}}}}}")
    with pytest.raises(ValueError, match=match):
        apsis.config.load(path)


def test_duplicate_key_in_config(tmp_path):
    """
    A config that contains the same key twice in the same mapping must raise `DuplicateKeyError`.
    """
    yaml_with_duplicate_db_key = """
    database:
        path: /first/path
        timeout: 120s
        path: /this/is/wrong/duplicate/key

    """

    cfg_file = tmp_path / "dup_key_cfg.yaml"
    cfg_file.write_text(yaml_with_duplicate_db_key)

    with pytest.raises(DuplicateKeyError):
        apsis.config.load(cfg_file)


def test_invalid_config_values_raise_errors(tmp_path, caplog):
    db_file = tmp_path / "test.db"
    db_file.touch()
    job_dir = tmp_path / "jobs"
    job_dir.mkdir()
    negative_duration = "-30s"
    cfg_with_negative_durations = f"""
    database:
        path: {db_file}
        timeout: {negative_duration}
    waiting:
        max_time: 5m
    job_dir: {job_dir}
    """

    cfg_file = tmp_path / "invalid_config.yaml"
    cfg_file.write_text(cfg_with_negative_durations)

    with pytest.raises(ValueError) as exc:
        apsis.config.load(cfg_file)
    assert f"database.timeout has negative duration: {negative_duration}" in str(exc.value)

    invalid_signal = "INVALID_SIGNAL"
    cfg_with_invalid_signal = f"""
    database:
        path: {db_file}
        timeout: 30s
    waiting:
        max_time: 5m
    program:
        timeout:
            duration: 3h
            signal: {invalid_signal}
    job_dir: {job_dir}
    """

    cfg_file.write_text(cfg_with_invalid_signal)

    with pytest.raises(ValueError) as exc:
        apsis.config.load(cfg_file)
    assert f"not a signal: {invalid_signal}" in str(exc.value)


def test_missing_config_values_not_set_to_none(tmp_path, caplog):
    """
    Test that the config check does not set missing values to None.
    """
    db_file = tmp_path / "test.db"
    db_file.touch()

    job_dir = tmp_path / "jobs"
    job_dir.mkdir()

    simple_cfg = f"""
    database:
        path: {db_file}
        timeout: 30s
    job_dir: {job_dir}
    """

    cfg_file = tmp_path / "simple_cfg.yaml"
    cfg_file.write_text(simple_cfg)
    cfg = apsis.config.load(cfg_file)
    assert "program" not in cfg
    assert "waiting" not in cfg
    assert "procstar" not in cfg
