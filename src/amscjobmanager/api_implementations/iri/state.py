"""Process-wide authenticated IRI connection state."""
from collections import defaultdict
from threading import RLock


from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Union

import httpx
from .config import MACHINE_IMPLEMENTATIONS,IRI_IMPLEMENTATIONS

if TYPE_CHECKING:
    from ...manager_config_models import IRIImplementationConfig, ManagerConfig

tokens = { "iriapi_transfer_base" : None, "globus_transfer" : None }

from ... import globus as globus_module
from ...globus import getPersonalStagingConfiguration, listSpecialGlobusEndpoints, replaceSpecialGlobusEndpoint

@dataclass
class IRIComputeClient:
    """Authenticated compute/filesystem connection for one IRI implementation."""

    implementation: str
    access_token: str = field(repr=False)
    http_client: httpx.Client = field(default_factory=httpx.Client)
    resource_map: dict[str, dict[str, Union[str, dict[str, str]]]] = field(
        default_factory=dict
    )
    project_map: dict[str, dict[str, str]] = field(default_factory=dict)
    token_type: str = "globus"
    project: str | None = None
    description: str | None = None
    token_id: str | None = None

    def close(self):
        self.http_client.close()


# Serialize initialization per credential context, not across unrelated sites.
# Workers can wait on shared authentication without closing each other's client.
_implementation_locks = defaultdict(RLock)
_transfer_lock = RLock()
iri_compute_clients: dict[str, IRIComputeClient] = {}
_implementation_credentials: dict[str, dict] = {}
_implementation_accounts: dict[str, list[str]] = {}
_transfer_token_path: str | None = None
_configuration_cache_directory: str | None = None
# The data-transfer API remains a separate, single service.
iri_transfer_client = httpx.Client()


def getMachineImplementation(machine: str) -> str:
    """Return a machine's implementation tag, rejecting unknown machines.

    Machine names are case-insensitive. This reads configuration and does not
    require an authenticated client.
    """
    machine = machine.lower()
    try:
        return MACHINE_IMPLEMENTATIONS[machine]
    except KeyError as exc:
        raise ValueError(f"Unknown IRI compute/filesystem machine: {machine!r}") from exc


def resolveImplementation(*, machine: str | None = None, implementation: str | None = None) -> str:
    """Return the implementation selected by a query's target arguments.

    At least one target is required. If both are given, the machine must belong
    to that implementation. Names are case-insensitive; authentication is
    checked separately when a client is retrieved.
    """
    if machine is None and implementation is None:
        raise ValueError("Specify machine or implementation")
    if implementation is not None:
        implementation = implementation.lower()
        if implementation not in IRI_IMPLEMENTATIONS:
            raise ValueError(f"Unknown IRI implementation: {implementation!r}")
    if machine is not None:
        machine_implementation = getMachineImplementation(machine)
        if implementation is not None and machine_implementation != implementation:
            raise ValueError(
                f"Machine {machine!r} belongs to {machine_implementation!r}, "
                f"not implementation {implementation!r}"
            )
        implementation = machine_implementation
    return implementation


def getImplementationClient(implementation: str) -> IRIComputeClient:
    """Return an authenticated client by implementation tag.

    implementation (str) is a case-insensitive provider name. Return its cached
    IRIComputeClient, authenticating and registering one if needed.
    Authenticate on first use and reuse the client thereafter. A known API
    definition alone is insufficient: credentials must have been configured.
    Directory validation belongs to sandbox checks, not client retrieval:
    ordinary reads and authentication do not probe registered sandbox roots.
    """
    with _implementation_locks[implementation.lower()]:
        implementation = implementation.lower()
        if implementation not in iri_compute_clients:
            settings = _implementation_credentials.get(implementation)
            if settings is None:
                raise RuntimeError(f"IRI implementation {implementation!r} is not configured")
            setupImplementationClient(implementation, **settings)
        return iri_compute_clients[implementation]


def getConfiguredImplementations() -> tuple[str, ...]:
    """Return providers selected by the user, without authenticating them."""
    return tuple(_implementation_credentials)


def getImplementationAccounts(implementation: str) -> list[str]:
    """Return a copy of the account list for a case-insensitive provider tag.

    Return an empty list when no accounts have been recorded. Modifying the
    returned list does not change stored accounts; use addImplementationAccount.
    This accessor performs no authentication, API requests, or file writes.
    """
    return list(_implementation_accounts.get(implementation.lower(), []))


def addImplementationAccount(implementation: str, account: str) -> None:
    """Append an account name to a provider's in-memory list unless already present.

    implementation is a case-insensitive provider tag; account is a
    case-sensitive name. Preserve insertion order and return None. No
    authentication, API requests, or configuration-file writes are performed.
    """
    accounts = _implementation_accounts.setdefault(implementation.lower(), [])
    if account not in accounts:
        accounts.append(account)


def getConfigurationCacheDirectory() -> str:
    """Return the configured discovery cache directory, or explain how to set it."""
    if _configuration_cache_directory is None:
        raise ValueError("Configure site_configuration_directory or supply cache_directory explicitly")
    return _configuration_cache_directory


def getTransferToken(service: str, *, authorization_parameters: dict | None = None) -> str:
    """Authenticate the transfer service on first use and return its token.

    service is 'iriapi_transfer_base' or 'globus_transfer'. Merely configuring
    transfer credentials does not trigger Globus login during manager setup.
    authorization_parameters forces a new interactive authorization satisfying
    a Globus challenge, replacing and persisting both transfer-service tokens.
    """
    with _transfer_lock:
        if service not in tokens:
            raise ValueError(f"Unknown transfer service: {service!r}")
        if tokens[service] is None or authorization_parameters is not None:
            if _transfer_token_path is None:
                raise RuntimeError("Globus transfers require implementations.iri.transferapi_key_path in the manager configuration")
            if authorization_parameters is None:
                setupIRIapiGlobusTransfer(_transfer_token_path)
            else:
                setupIRIapiGlobusTransfer(_transfer_token_path, authorization_parameters=authorization_parameters)
        return tokens[service]


def setupImplementationClient(
    implementation: str, token_path: str, token_type: str = "globus"
) -> IRIComputeClient:
    """Immediately authenticate and register a client without validating directories.

    implementation (str) identifies a provider; token_path (str) locates its
    credential file; token_type (str) selects 'globus' (default) or 'amsc_pat'.
    Return IRIComputeClient, the newly authenticated and registered client.
    The implementation must already have an API definition. Replaces and closes
    any previous client only after authentication succeeds. This supports
    discovery before machine and filesystem mappings are known. Subsequent API
    calls and sandbox probes reuse the registered client.
    """
    with _implementation_locks[implementation.lower()]:
        implementation = implementation.lower()
        client = setupIRIapiCompute(implementation, token_path, token_type=token_type)
        previous = iri_compute_clients.get(implementation)
        if previous is not None and previous is not client:
            previous.close()
        iri_compute_clients[implementation] = client
        _implementation_credentials[implementation] = {"token_path": token_path, "token_type": token_type}
        return getImplementationClient(implementation)


def _close_compute_clients():
    for client in iri_compute_clients.values():
        client.close()
    iri_compute_clients.clear()

def setupWorkflowAgentFromConfig(config: "ManagerConfig") -> dict:
    """Initialize from a manager configuration and return its sandbox mapping.

    Preserves lazy authentication and deferred remote sandbox validation.
    The field-based setupWorkflowAgent remains available for explicit setup.
    """
    from ...api_general import _initializeBackends

    return _initializeBackends(config, simulate=False)


def setupWorkflowAgent(iri_implementations: dict, iriapi_transfer_key_path: str | None,
                       work_dir: dict, globus_personal_endpoint_config=None,
                       iri_config_cache_directory: str | None = None):
    """Configure IRI and local execution from individual settings.

    iri_implementations maps provider names to credential and discovery settings.
    iriapi_transfer_key_path is the optional transfer token path. work_dir maps
    machines to sandbox roots. globus_personal_endpoint_config configures optional
    staging. iri_config_cache_directory selects optional user site definitions.
    Return the normalized sandbox mapping.
    """
    from ...manager_config_models import GlobusPersonalEndpointConfig, ManagerConfig

    # Convert the field-based interface while preserving its returned path shapes.
    sandboxes = {machine.lower(): roots for machine, roots in work_dir.items()}
    config = ManagerConfig(
        implementations={"iri": {"providers": iri_implementations,
                                 "transferapi_key_path": iriapi_transfer_key_path}},
        sandbox_directories={machine: [roots] if isinstance(roots, str) else roots
                             for machine, roots in sandboxes.items()},
        globus_personal_endpoint=None if globus_personal_endpoint_config is None else
        GlobusPersonalEndpointConfig.model_validate(globus_personal_endpoint_config, from_attributes=True),
        site_configuration_directory=None if iri_config_cache_directory is None else str(iri_config_cache_directory),
    )
    setupWorkflowAgentFromConfig(config)
    return sandboxes


def initializeIRI(iri_implementations: dict[str, "IRIImplementationConfig"],
                  transfer_token_path: str | None,
                  site_directory: str | None) -> None:
    """Install credentials for configured IRI providers after loading their site definitions.

    iri_implementations maps provider names to user settings. transfer_token_path
    configures the optional legacy transfer service. site_directory
    is the optional site definition directory. Return None. Authenticate lazily
    when the APIs are used.
    """
    global _transfer_token_path, _configuration_cache_directory
    normalized_implementations = {
        name.lower(): settings for name, settings in iri_implementations.items()
    }
    missing = normalized_implementations.keys() - IRI_IMPLEMENTATIONS.keys()
    if missing:
        raise ValueError(f"No IRI site definition for {', '.join(sorted(missing))}. "
                         "Add a site JSON file or run utilities/discover_iri.py with --api-url and --api-version.")

    _configuration_cache_directory = site_directory
    _close_compute_clients()
    _implementation_credentials.clear()
    _implementation_accounts.clear()
    for implementation, settings in normalized_implementations.items():
        _implementation_accounts[implementation] = list(dict.fromkeys(settings.accounts))
        _implementation_credentials[implementation] = {
            "token_path": settings.token_path,
            "token_type": settings.token_type,
        }

    tokens.update(iriapi_transfer_base=None, globus_transfer=None)
    _transfer_token_path = transfer_token_path


def requireGlobusFallback(machine: str, operation: str) -> None:
    """Reject an operation whose Globus fallback lacks a personal endpoint.

    Operations handled natively or without a Globus fallback are unaffected.
    The check reads the endpoint configured in this module at call time.
    """
    if (
        getFilesystemOperationHandling(machine, operation) == "globus"
        and globus_module.globus_personal_endpoint is None
    ):
        implementation = getMachineImplementation(machine)
        raise RuntimeError(
            f"{operation} on {implementation!r} requires the Globus fallback; "
            "configure globus_personal_endpoint in the manager configuration"
        )


# Import after the connection state is defined: auth uses that shared state.
from .auth import setupIRIapiCompute, setupIRIapiGlobusTransfer
from .filesystem import getFilesystemOperationHandling
