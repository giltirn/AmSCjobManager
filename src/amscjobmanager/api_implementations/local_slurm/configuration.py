"""User-defined routes for the Slurm client on the manager host."""

from typing import Literal

from pydantic import ConfigDict, Field

from ...site_configuration import GlobusFilesystem, SiteConfigurationPayload, registerSiteConfigurationSchema
from ..slurm import SlurmQueueMap as SlurmQueueMap, SlurmSettings

@registerSiteConfigurationSchema
class LocalSlurmSiteConfiguration(SiteConfigurationPayload, SlurmSettings):
    """Name a manager-host Slurm target and optionally map its Globus filesystems."""

    model_config = ConfigDict(extra="forbid")
    api_implementation: Literal["local_slurm"]
    machine: str = Field(pattern=r"^[a-zA-Z][a-zA-Z0-9_-]*$")
    globus_filesystems: list[GlobusFilesystem] = Field(default_factory=list)
