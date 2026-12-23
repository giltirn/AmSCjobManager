"""User-defined routes for the Slurm client on the manager host."""

from typing import Literal

from pydantic import ConfigDict, Field

from ...site_configuration import GlobusFilesystem, SiteConfigurationPayload, registerSiteConfigurationSchema

SlurmQueueMap = Literal["qos", "partition"]
"""Select which Slurm option receives a workflow's queue name."""


@registerSiteConfigurationSchema
class LocalSlurmSiteConfiguration(SiteConfigurationPayload):
    """Name a manager-host Slurm target and optionally map its Globus filesystems."""

    model_config = ConfigDict(extra="forbid")
    api_implementation: Literal["local_slurm"]
    machine: str = Field(pattern=r"^[a-zA-Z][a-zA-Z0-9_-]*$")
    queue_map: SlurmQueueMap
    queues: list[str] = Field(description="Queue names that passed discovery or were supplied by the user.")
    constraint: str | None = Field(default=None, min_length=1,
                                   description="Slurm node feature expression passed as --constraint.")
    globus_filesystems: list[GlobusFilesystem] = Field(default_factory=list)
