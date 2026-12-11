"""ECS abstraction layer for AWS ECS operations."""

import asyncio
import logging
import re
from typing import Dict, List, Optional

import boto3

logger = logging.getLogger(__name__)


class ECSTaskStartError(Exception):
    def __init__(self, failures: list):
        self.failures = failures
        details = "; ".join(
            f"{f.get('reason', 'Unknown')}: {f.get('detail', 'No details')}" for f in failures
        )
        super().__init__(f"ECS task failed to start: {details}")


GB_TO_GIB = (1000**3) / (1024**3)
GB_TO_MIB = GB_TO_GIB * 1024

# Task-level resource overhead to account for ECS agent and container runtime
TASK_MEMORY_OVERHEAD_MIB = 512
TASK_CPU_OVERHEAD_UNITS = 256

TASK_MIN_MEMORY_MIB = 2048
TASK_MIN_CPU_UNITS = 1024

GP3_MAX_IOPS = 16000
GP3_IOPS_PER_GIB = 500  # Max ratio: 500 IOPS per GiB
GP3_MAX_THROUGHPUT_MIB = 1000  # MiB/s
GP3_THROUGHPUT_PER_IOPS = 0.25  # Max ratio: 0.25 MiB/s per IOPS


# Zone names are interpolated into a cluster query expression, so only literal
# names are allowed, e.g. `us-east-1a` or `us-west-2-lax-1a`.
AVAILABILITY_ZONE_RE = re.compile(r"[a-z0-9-]+")


def check_availability_zones(availability_zones: List[str]) -> List[str]:
    """
    Checks that each item is a literal availability zone name.

    :raise ValueError:
      If any item is not a literal zone name.
    """
    zones = list(availability_zones)
    invalid = [
        z for z in zones if not isinstance(z, str) or AVAILABILITY_ZONE_RE.fullmatch(z) is None
    ]
    if invalid:
        raise ValueError(f"invalid availability zone names: {invalid!r}")
    return zones


def availability_zone_constraint(availability_zones: List[str]) -> Dict:
    """
    Returns the ECS placement constraint that restricts a task to container
    instances in any of `availability_zones`.
    """
    zones = check_availability_zones(availability_zones)
    return {
        "type": "memberOf",
        "expression": f"attribute:ecs.availability-zone in [{', '.join(zones)}]",
    }


class ECSTaskManager:
    def __init__(
        self,
        cluster_name: str,
        region: str,
        ebs_volume_role_arn: str,
        container_name: str,
        default_mem_gb: float,
        default_vcpu: float,
        default_disk_gb: int,
        retain_ebs: bool = False,
    ):
        self.cluster_name = cluster_name
        self.region = region
        self.ebs_volume_role_arn = ebs_volume_role_arn
        self.container_name = container_name
        self.default_mem_gb = default_mem_gb
        self.default_vcpu = default_vcpu
        self.default_disk_gb = default_disk_gb
        self.retain_ebs = retain_ebs
        self._ecs_client = None

    @property
    def ecs_client(self):
        if self._ecs_client is None:
            self._ecs_client = boto3.client("ecs", region_name=self.region)
        return self._ecs_client

    def _create_ebs_volume_config(self, disk_gb: int) -> List[Dict]:
        disk_gib = int(disk_gb * GB_TO_GIB)
        # Use maximum IOPS and throughput allowed for the volume size
        iops = min(GP3_IOPS_PER_GIB * disk_gib, GP3_MAX_IOPS)
        throughput = min(int(iops * GP3_THROUGHPUT_PER_IOPS), GP3_MAX_THROUGHPUT_MIB)
        return [
            {
                "name": "procstar-data",
                "managedEBSVolume": {
                    "sizeInGiB": disk_gib,
                    "volumeType": "gp3",
                    "iops": iops,
                    "throughput": throughput,
                    "encrypted": True,
                    "filesystemType": "ext4",
                    "roleArn": self.ebs_volume_role_arn,
                    "terminationPolicy": {"deleteOnTermination": not self.retain_ebs},
                },
            }
        ]

    async def start_task(
        self,
        task_definition: str,
        mem_gb: float,
        vcpu: float,
        disk_gb: int,
        environment_overrides: Optional[Dict[str, str]] = None,
        command_override: Optional[List[str]] = None,
        tags: Optional[List[Dict[str, str]]] = None,
        task_role_arn: Optional[str] = None,
        availability_zones: Optional[List[str]] = None,
    ) -> str:
        memory_mib = int(mem_gb * GB_TO_MIB)
        cpu_units = int(vcpu * 1024)

        container_override = {
            "name": self.container_name,
            "memory": memory_mib,
            "cpu": cpu_units,
        }

        if environment_overrides:
            container_override["environment"] = [
                {"name": k, "value": v} for k, v in environment_overrides.items()
            ]

        if command_override:
            container_override["command"] = command_override

        task_memory = max(memory_mib + TASK_MEMORY_OVERHEAD_MIB, TASK_MIN_MEMORY_MIB)
        task_cpu = max(cpu_units + TASK_CPU_OVERHEAD_UNITS, TASK_MIN_CPU_UNITS)

        overrides = {
            "containerOverrides": [container_override],
            "memory": str(task_memory),
            "cpu": str(task_cpu),
        }

        if task_role_arn is not None:
            overrides["taskRoleArn"] = task_role_arn
            logger.info(f"Overriding task role to: {task_role_arn}")

        volume_configurations = self._create_ebs_volume_config(disk_gb)

        run_task_params = {
            "cluster": self.cluster_name,
            "taskDefinition": task_definition,
            "volumeConfigurations": volume_configurations,
            "overrides": overrides,
        }

        if availability_zones:
            run_task_params["placementConstraints"] = [
                availability_zone_constraint(availability_zones)
            ]

        if tags:
            run_task_params["tags"] = tags

        response = await asyncio.get_event_loop().run_in_executor(
            None,
            lambda: self.ecs_client.run_task(**run_task_params),
        )

        if not response.get("tasks"):
            raise ECSTaskStartError(response.get("failures", []))

        task_arn = response["tasks"][0]["taskArn"]
        logger.info(f"Started ECS task: {task_arn}")

        return task_arn
