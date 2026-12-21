"""Packaged IRI defaults and the process-wide implementation registry.

User cache entries loaded during setup replace same-name packaged definitions.
"""

from ...site_configuration import SiteConfiguration, getPackagedSiteConfigurations
from .configuration_models import DiscoveredImplementation

IRI_IMPLEMENTATIONS = {}
MACHINE_IMPLEMENTATIONS = {}


TRANSFER_API_BASE = "https://amsc-data-api.nersc.gov"


def registerImplementation(name: str, definition: dict) -> None:
    """Register definition (dict) under the IRI provider name (str)."""
    registerImplementations({name: definition})


def registerImplementations(definitions: dict[str, dict]) -> None:
    """Overlay definitions keyed by provider name and validate the final machine index.

    Return None and update both registries in place on success. Raise ValueError
    on duplicate IRI machine routes or invalid API versions before publishing.
    """
    machines = buildMachineIndex(definitions)
    IRI_IMPLEMENTATIONS.update(definitions)
    MACHINE_IMPLEMENTATIONS.clear()
    MACHINE_IMPLEMENTATIONS.update(machines)


def buildMachineIndex(definitions: dict[str, dict]) -> dict[str, str]:
    """Return the machine-to-provider map for the proposed definition overrides.

    definitions maps provider names to IRI payloads. Validate API versions and
    unique machine routes against the current registry without modifying it.
    """
    machines = {machine: owner for machine, owner in MACHINE_IMPLEMENTATIONS.items()
                if owner not in definitions}
    for name, definition in definitions.items():
        version = definition["api_version"]
        if type(version) is not int or version not in {1, 2}:
            raise ValueError(f"Implementation {name!r} must have integer api_version 1 or 2")
        for machine in definition["machines"]:
            if machine in machines:
                raise ValueError(
                    f"Machine {machine!r} already belongs to IRI implementation {machines[machine]!r}; "
                    f"cannot also register it under {name!r}"
                )
            machines[machine] = name
    return machines


def getImplementationAPIVersion(name: str) -> int:
    """Read the explicitly configured integer IRI version."""
    return IRI_IMPLEMENTATIONS[name]["api_version"]


def registerSiteDefinitions(sites: dict[str, SiteConfiguration]) -> None:
    """Register the IRI payloads in sites, a mapping of site names to validated definitions."""
    registerImplementations({
        name: entry.configuration.model_dump(exclude={"api_implementation"}) |
        {"api_base": entry.configuration.api_base.rstrip("/")}
        for name, entry in sites.items()
        if isinstance(entry.configuration, DiscoveredImplementation)
    })


# Keep the bundled definitions available for direct IRI queries before setup.
registerSiteDefinitions(getPackagedSiteConfigurations())
