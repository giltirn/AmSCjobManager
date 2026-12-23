"""Site settings for manager-host execution and MPI."""

from typing import Literal

from pydantic import ConfigDict

from ...local_api import configureMPILauncher
from ...mpi import MPILauncher
from ...site_configuration import SiteConfigurationPayload, registerSiteConfigurationSchema


@registerSiteConfigurationSchema
class LocalSiteConfiguration(SiteConfigurationPayload):
    """Configure the local MPI launcher. None leaves only direct execution available."""

    model_config = ConfigDict(extra="forbid")
    api_implementation: Literal["local"]
    mpi_launcher: MPILauncher | None = None
    mpi_preamble: str | None = None


def initializeLocal(configuration: LocalSiteConfiguration) -> None:
    """Apply the validated local payload's MPI launcher and preamble settings and return None."""
    configureMPILauncher(configuration.mpi_launcher, preamble=configuration.mpi_preamble)
