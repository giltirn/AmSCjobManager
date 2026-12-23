"""Site and user settings for the shared SSH backend."""

from pathlib import PurePosixPath
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

from ...mpi import MPILauncher
from ..slurm import SlurmSettings
from ...site_configuration import SiteConfigurationPayload, registerSiteConfigurationSchema

SSHRoute = Literal["ssh_exec", "ssh_mpi", "ssh_slurm"]


class SSHMachineConfiguration(BaseModel):
    """Host, TCP port, routes and optional remote compute state directory."""

    model_config = ConfigDict(extra="forbid")
    host: str = Field(min_length=1)
    port: int = Field(default=22, gt=0, le=65535)
    routes: set[SSHRoute] = Field(default_factory=lambda: {"ssh_exec"}, min_length=1)
    job_state_directory: str | None = None
    supervisor_strategy: Literal["file", "pid"] = "file"
    mpi_launcher: MPILauncher | None = None
    mpi_preamble: str | None = None
    slurm: SlurmSettings | None = None

    @field_validator("job_state_directory")
    @classmethod
    def validateJobStateDirectory(cls, directory: str | None) -> str | None:
        """Return the absolute remote state path or None for filesystem-only SSH."""
        if directory is not None:
            path = PurePosixPath(directory)
            if (not path.is_absolute() or path == PurePosixPath("/") or directory.startswith("//")
                    or ".." in path.parts or "~" in directory or "\0" in directory):
                raise ValueError("job_state_directory must be an absolute remote directory without '~' or '..'")
        return directory


@registerSiteConfigurationSchema
class SSHSiteConfiguration(SiteConfigurationPayload):
    """Group SSH machines under a named site definition."""

    model_config = ConfigDict(extra="forbid")
    api_implementation: Literal["ssh"]
    machines: dict[str, SSHMachineConfiguration] = Field(min_length=1)
