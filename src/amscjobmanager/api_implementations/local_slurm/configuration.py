"""User-defined routes for the Slurm client on the manager host."""

from pathlib import PurePosixPath
from typing import Annotated, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator

from ...site_configuration import SiteConfigurationPayload, registerSiteConfigurationSchema

SlurmQueueMap = Literal["qos", "partition"]
"""Select which Slurm option receives a workflow's queue name."""


class SlurmGlobusFilesystem(BaseModel):
    """Map absolute host filesystem roots to one absolute collection root."""

    model_config = ConfigDict(extra="forbid")
    endpoint: UUID
    filesystem_roots: Annotated[list[str], Field(min_length=1)]
    globus_root: str

    @field_validator("filesystem_roots", "globus_root")
    @classmethod
    def validateRoots(cls, value: str | list[str]) -> str | list[str]:
        """Return value unchanged if each host or collection root is absolute and unambiguous."""
        for root in ([value] if isinstance(value, str) else value):
            path = PurePosixPath(root)
            if not path.is_absolute() or root.startswith("//") or ".." in path.parts or "~" in root:
                raise ValueError("Globus mapping roots must be absolute paths without '..' or '~'")
        return value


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
    globus_filesystems: list[SlurmGlobusFilesystem] = Field(default_factory=list)
