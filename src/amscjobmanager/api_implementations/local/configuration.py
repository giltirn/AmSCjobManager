"""Site settings for manager-host execution and MPI."""

from pathlib import Path
from typing import Annotated, Literal

from pydantic import ConfigDict, StringConstraints, field_validator

from ...local_api import configureMPILauncher
from ...site_configuration import SiteConfigurationPayload, registerSiteConfigurationSchema


@registerSiteConfigurationSchema
class LocalSiteConfiguration(SiteConfigurationPayload):
    """Configure the local MPI launcher. None leaves only direct execution available."""

    model_config = ConfigDict(extra="forbid")
    api_implementation: Literal["local"]
    mpi_launcher: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, pattern=r"^[^~]*$")] | None = None

    @field_validator("mpi_launcher")
    @classmethod
    def validateLauncher(cls, launcher: str | None) -> str | None:
        """Return launcher if it is None, an executable name, or an absolute path."""
        if launcher is not None:
            path = Path(launcher)
            if not path.is_absolute() and ("/" in launcher or any(char.isspace() for char in launcher)):
                raise ValueError("MPI launcher must be an executable name or absolute path")
        return launcher


def initializeLocal(configuration: LocalSiteConfiguration) -> None:
    """Apply the validated local payload's MPI launcher setting and return None."""
    configureMPILauncher(configuration.mpi_launcher)
