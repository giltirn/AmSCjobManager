"""Registration and initialization inputs for general API backends."""

from dataclasses import dataclass
from types import ModuleType
from typing import TYPE_CHECKING, Protocol

from ..site_configuration import SiteConfiguration

if TYPE_CHECKING:
    from ..manager_config_models import ManagerConfig


@dataclass(frozen=True)
class BackendSetup:
    """Supply manager settings, overridden site names and simulation mode to initializers."""

    config: "ManagerConfig"
    user_site_names: frozenset[str]
    simulate: bool


class MachineBackend(Protocol):
    """Define setup, live route lookup, and inventory for one site configuration type."""

    def initializeBackend(self, sites: dict[str, SiteConfiguration], setup: BackendSetup) -> list[str]:
        """Apply sites keyed by name and user settings from setup without connecting.

        An empty sites mapping clears backend-specific configuration where applicable.
        Return configured machine names for SPOOF when setup.simulate is True.
        """
        ...

    def getMachineBackends(self, machine: str) -> dict[str, ModuleType]:
        """Return operation modules by route name for a lowercase machine, or an empty dict."""
        ...

    def getKnownMachines(self) -> list[str]:
        """Return lowercase machine names configured for real use."""
        ...


machine_backends: dict[str, MachineBackend] = {}
"""Backend modules indexed by their site payload's api_implementation tag."""


def registerMachineBackend(tag: str, backend: MachineBackend) -> None:
    """Register backend under its site payload tag (str). Return None.

    Register the payload schema separately before loading site configuration files.
    """
    if tag in machine_backends:
        raise ValueError(f"Machine backend {tag!r} is already registered")
    machine_backends[tag] = backend
