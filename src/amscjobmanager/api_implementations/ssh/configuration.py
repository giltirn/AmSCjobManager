"""Site and user settings for the shared SSH backend."""

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

from ...site_configuration import SiteConfigurationPayload, registerSiteConfigurationSchema

SSHRoute = Literal["ssh_exec", "ssh_mpi", "ssh_slurm"]


class SSHMachineConfiguration(BaseModel):
    """Host, TCP port, and enabled SSH routes for one configured machine."""

    model_config = ConfigDict(extra="forbid")
    host: str = Field(min_length=1)
    port: int = Field(default=22, gt=0, le=65535)
    routes: set[SSHRoute] = Field(default_factory=lambda: {"ssh_exec"}, min_length=1)


@registerSiteConfigurationSchema
class SSHSiteConfiguration(SiteConfigurationPayload):
    """Group SSH machines under a named site definition."""

    model_config = ConfigDict(extra="forbid")
    api_implementation: Literal["ssh"]
    machines: dict[str, SSHMachineConfiguration] = Field(min_length=1)
