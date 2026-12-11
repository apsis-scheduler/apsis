import asyncio

import pytest

from apsis.exc import SchemaError
from apsis.program import Program
from apsis.program.procstar.aws.ecs import availability_zone_constraint
from apsis.program.procstar.aws.ecs_agent import (
    Argv,
    BoundProcstarECSProgram,
    ProcstarECSProgram,
    RunningProcstarECSProgram,
)

# -------------------------------------------------------------------------------

ECS_CFG = {
    "procstar": {
        "agent": {
            "ecs": {
                "cluster_name": "c",
                "container_name": "ct",
                "default_task_definition": "td",
                "region": "us-east-1",
                "log_group": "lg",
                "log_stream_prefix": "lsp",
                "aws_account_id": "123456789012",
                "ebs_volume_role": "role",
                "default_mem_gb": 4,
                "default_vcpu": 2,
                "default_disk_gb": 20,
            }
        }
    }
}


def test_run_args_env_vars_ecs():
    """ECS jobs expose run args as APSIS_ARG_* via the shared proc spec."""
    args = {"date": "2026-09-01", "database": "asd_hoard"}
    bound = ProcstarECSProgram(run_spec=Argv(["/usr/bin/echo", "hi"])).bind({})
    running = RunningProcstarECSProgram("r1", bound, ECS_CFG)
    running.args = args

    env = running._spec.to_jso()["env"]["vars"]
    assert env["APSIS_RUN_ID"] == "r1"
    assert env["APSIS_ARG_date"] == "2026-09-01"
    assert env["APSIS_ARG_database"] == "asd_hoard"


def test_no_run_args_env_ecs():
    """Without applied args, the ECS proc spec sets only APSIS_RUN_ID and APSIS_JOB_ID."""
    bound = ProcstarECSProgram(run_spec=Argv(["/usr/bin/echo", "hi"])).bind({})
    running = RunningProcstarECSProgram("r1", bound, ECS_CFG)
    running.job_id = "job1"
    assert running._spec.to_jso()["env"]["vars"] == {"APSIS_RUN_ID": "r1", "APSIS_JOB_ID": "job1"}


def test_run_args_not_in_jso():
    """Run args are never serialized on the ECS program (rollback safety)."""
    program = ProcstarECSProgram(run_spec=Argv(["/usr/bin/echo", "hi"])).bind({})
    assert "args" not in program.to_jso()


# -------------------------------------------------------------------------------
# availability_zones

ARGV = ["/usr/bin/echo", "hi"]
ZONES = ["us-east-1a", "us-east-1c"]

# Config that also declares the zones the cluster runs in.
AZ_CFG = {
    "procstar": {
        "agent": {
            "ecs": {
                **ECS_CFG["procstar"]["agent"]["ecs"],
                "availability_zones": ["us-east-1a", "us-east-1b", "us-east-1c"],
            }
        }
    }
}


class _FakeECSClient:
    def __init__(self):
        self.calls = []

    def run_task(self, **params):
        self.calls.append(params)
        return {"tasks": [{"taskArn": "arn:aws:ecs:us-east-1:123456789012:task/c/abc"}]}


def _pre_start(running):
    """Runs `_pre_start` against a fake ECS client; returns the RunTask params."""
    client = _FakeECSClient()
    running.ecs_manager._ecs_client = client
    asyncio.run(running._pre_start("proc-id"))
    assert len(client.calls) == 1
    return client.calls[0]


def test_availability_zones_jso_roundtrip():
    program = ProcstarECSProgram.from_jso({"argv": ARGV, "availability_zones": list(ZONES)})
    assert program.availability_zones == ZONES
    assert program.to_jso()["availability_zones"] == ZONES

    bound = program.bind({})
    assert bound.availability_zones == ZONES
    assert bound.to_jso()["availability_zones"] == ZONES
    # Round trip through the typed JSO, as when a run is reloaded from the database.
    reloaded = Program.from_jso(bound.to_jso())
    assert isinstance(reloaded, BoundProcstarECSProgram)
    assert reloaded.availability_zones == ZONES


def test_availability_zones_absent_not_serialized():
    """Jobs that don't use the field produce the same JSO as before (rollback safety)."""
    program = ProcstarECSProgram.from_jso({"argv": ARGV})
    assert program.availability_zones is None
    assert "availability_zones" not in program.to_jso()
    bound = program.bind({})
    assert bound.availability_zones is None
    assert "availability_zones" not in bound.to_jso()


def test_availability_zones_template():
    """Items may be templates, and a single string may expand to a comma-separated list."""
    program = ProcstarECSProgram.from_jso({"argv": ARGV, "availability_zones": ["{{ az }}"]})
    assert program.bind({"az": "us-east-1b"}).availability_zones == ["us-east-1b"]

    program = ProcstarECSProgram.from_jso({"argv": ARGV, "availability_zones": "{{ zones }}"})
    assert program.to_jso()["availability_zones"] == ["{{ zones }}"]
    assert program.bind({"zones": "us-east-1a, us-east-1c"}).availability_zones == ZONES
    with pytest.raises(ValueError):
        program.bind({"zones": " , "})


@pytest.mark.parametrize(
    "value", [[], "", "  ", [""], ["us-east-1a", 1], {"a": "b"}, 42, ",", [" , "]]
)
def test_availability_zones_invalid(value):
    with pytest.raises(SchemaError):
        ProcstarECSProgram.from_jso({"argv": ARGV, "availability_zones": value})


def test_availability_zones_literal_comma_string():
    """A static comma-separated string is accepted at load and split when bound."""
    program = ProcstarECSProgram.from_jso(
        {"argv": ARGV, "availability_zones": "us-east-1a, us-east-1c"}
    )
    assert program.to_jso()["availability_zones"] == ["us-east-1a, us-east-1c"]
    assert program.bind({}).availability_zones == ZONES


@pytest.mark.parametrize(
    "zone",
    [
        # Would widen the cluster query to every Linux host.
        "us-east-1a] or attribute:ecs.os-type in [linux",
        "US-EAST-1A",
        "us east 1a",
        "us-east-1a;",
        "attribute:ecs.availability-zone",
    ],
)
def test_availability_zones_literal_names_only(zone):
    """Only literal zone names reach the ECS placement expression."""
    program = ProcstarECSProgram.from_jso({"argv": ARGV, "availability_zones": ["{{ az }}"]})
    with pytest.raises(ValueError, match="invalid availability zone names"):
        program.bind({"az": zone})
    # Static values are rejected already when the job is loaded.
    with pytest.raises(SchemaError, match="invalid availability zone names"):
        ProcstarECSProgram.from_jso({"argv": ARGV, "availability_zones": [zone]})
    # The constraint builder is the last line of defense.
    with pytest.raises(ValueError, match="invalid availability zone names"):
        availability_zone_constraint([zone])


def test_availability_zone_constraint_literal_names():
    # Local and GovCloud zone names are literal too; a comma-joined pair is not one zone.
    expr = availability_zone_constraint(["us-west-2-lax-1a", "us-gov-west-1a"])["expression"]
    assert expr == "attribute:ecs.availability-zone in [us-west-2-lax-1a, us-gov-west-1a]"
    with pytest.raises(ValueError):
        availability_zone_constraint(["us-east-1a, us-east-1c"])


def test_pre_start_places_in_availability_zones():
    bound = ProcstarECSProgram(run_spec=Argv(ARGV), availability_zones=ZONES).bind({})
    running = RunningProcstarECSProgram("r1", bound, AZ_CFG)
    params = _pre_start(running)
    assert params["placementConstraints"] == [
        {
            "type": "memberOf",
            "expression": "attribute:ecs.availability-zone in [us-east-1a, us-east-1c]",
        }
    ]
    assert running._get_base_metadata()["aws_ecs"]["availability_zones"] == ZONES


def test_pre_start_no_placement_constraints_by_default():
    bound = ProcstarECSProgram(run_spec=Argv(ARGV)).bind({})
    running = RunningProcstarECSProgram("r1", bound, AZ_CFG)
    params = _pre_start(running)
    assert "placementConstraints" not in params
    assert "availability_zones" not in running._get_base_metadata()["aws_ecs"]


def test_pre_start_rejects_zone_outside_cluster():
    bound = ProcstarECSProgram(
        run_spec=Argv(ARGV), availability_zones=["us-east-1a", "eu-west-1a"]
    ).bind({})
    running = RunningProcstarECSProgram("r1", bound, AZ_CFG)
    client = _FakeECSClient()
    running.ecs_manager._ecs_client = client
    with pytest.raises(ValueError, match="eu-west-1a"):
        asyncio.run(running._pre_start("proc-id"))
    assert client.calls == []


def test_pre_start_without_cluster_zones_does_not_validate():
    bound = ProcstarECSProgram(run_spec=Argv(ARGV), availability_zones=["eu-west-1a"]).bind({})
    running = RunningProcstarECSProgram("r1", bound, ECS_CFG)
    params = _pre_start(running)
    assert params["placementConstraints"][0]["expression"].endswith("in [eu-west-1a]")
