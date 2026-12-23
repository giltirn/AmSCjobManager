"""Shared Globus credentials, path resolution, sandboxing, and transfer dispatch."""

import json
import os
import pathlib
import shutil
import tempfile
import time
import uuid
from functools import partial, wraps
from importlib.resources import files
from inspect import Parameter, signature
from pathlib import Path
from typing import TYPE_CHECKING, Callable, Literal
from uuid import UUID

from . import globals as manager_globals
from .globals import checkSafePath
from .local_api import getAbsoluteLocalPath
from .logging import wfapiLog
from .site_configuration import GlobusFilesystem, SiteConfiguration, getPackagedSiteConfigurations, loadGlobusAliases

if TYPE_CHECKING:
    from .manager_config_models import ManagerConfig

special_globus_endpoints: dict[str, str] = {}
"""Case-insensitive aliases configured by the sites and personal staging settings."""

globus_personal_endpoint: dict[str, str] | None = None
"""The optional personal collection and its two staging roots."""

_machine_routes: dict[str, tuple[GlobusFilesystem, ...]] | None = None
"""Collection mappings indexed by machine. None defers loading bundled defaults."""

def loadGlobusTokens(token_file: Path) -> dict | None:
    """Return the JSON token file at token_file (Path) as a dict, or None if absent."""
    if "~" in str(token_file):
        raise ValueError("Credential paths containing '~' are not supported")
    try:
        with token_file.open(encoding="utf-8") as handle:
            return json.load(handle)
    except FileNotFoundError:
        return None


def saveGlobusTokens(token_file: Path, tokens: dict) -> None:
    """Atomically write a private JSON token file.

    token_file names the destination Path. tokens is the dictionary to encode
    as JSON. Create missing parent directories and return None after replacing
    the file.
    """
    if "~" in str(token_file):
        raise ValueError("Credential paths containing '~' are not supported")
    token_file.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(dir=token_file.parent, mode="w",
                                         encoding="utf-8", delete=False) as handle:
            temporary = Path(handle.name)
            json.dump(tokens, handle, indent=2)
        os.replace(temporary, token_file)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def configureCollections(sites: dict[str, SiteConfiguration], personal_endpoint=None, *,
                         site_directory: Path | None = None) -> None:
    """Install collection aliases, machine mappings and optional personal staging.

    sites maps site names to SiteConfiguration objects. personal_endpoint is
    a GlobusPersonalEndpointConfig or None to disable personal staging.
    site_directory is the user directory (Path) to check for globus_aliases.json,
    or None to load only bundled standalone aliases. Validate the mappings,
    replace the shared collection configuration, and return None.
    """
    global _machine_routes, globus_personal_endpoint
    aliases = {}
    routes = {}
    alias_sources = []
    for site in sites.values():
        definition = site.getGlobusConfiguration()
        if definition is None:
            continue
        alias_sources.append((definition.aliases, True))
        for machine, mappings in definition.machines.items():
            routes.setdefault(machine.lower(), []).extend(mappings)

    # Retain packaged site aliases as defaults for older user site overrides.
    alias_sources.extend((site.globus.aliases, False) for site in getPackagedSiteConfigurations().values()
                         if site.globus is not None)
    # Standalone aliases are additive. They must agree with both site aliases
    # and any other standalone file that defines the same name.
    alias_sources.append((loadGlobusAliases(files("amscjobmanager").joinpath("site_configurations")), True))
    if site_directory is not None:
        alias_sources.append((loadGlobusAliases(site_directory), True))

    for source, require_agreement in alias_sources:
        for alias, endpoint in source.items():
            key = alias.lower()
            if key == "personal":
                raise ValueError("Globus alias 'personal' is reserved for manager staging")
            existing = aliases.setdefault(key, str(endpoint))
            if require_agreement and existing != str(endpoint):
                raise ValueError(f"Conflicting Globus collection IDs for alias {alias!r}")

    staging = personal_endpoint.model_dump() if personal_endpoint is not None else None
    if staging is not None:
        aliases["personal"] = staging["endpoint_uuid"].lower()
    # Validate the mappings before installing them. Each endpoint must be a
    # known alias or a valid UUID, and a machine's filesystem root must map
    # to a single Globus root within each collection, even through aliases.
    # This prevents a case where the config json specifies filesystem paths for the same collection, one by uuid and another by alias, and they disagree
    for machine, mappings in routes.items():
        roots = {}
        for mapping in mappings:
            endpoint = mapping.endpoint.lower()
            if endpoint not in aliases:
                try:
                    UUID(endpoint)
                except ValueError:
                    raise ValueError(f"Unknown Globus collection alias {endpoint!r} for {machine!r}") from None
            for root in mapping.filesystem_roots:
                location = (aliases.get(endpoint, endpoint), str(pathlib.PurePosixPath(mapping.globus_root)))
                normalized_root = pathlib.PurePosixPath(root)
                # Distinct collections may serve the same machine root. The
                # path resolver will require an explicit collection in that case.
                by_endpoint = roots.setdefault(normalized_root, {})
                if location[0] in by_endpoint and by_endpoint[location[0]] != location[1]:
                    raise ValueError(f"Conflicting Globus mappings for {machine!r}:{root}")
                by_endpoint[location[0]] = location[1]
    special_globus_endpoints.clear()
    special_globus_endpoints.update(aliases)
    _machine_routes = {machine: tuple(mappings) for machine, mappings in routes.items()}
    globus_personal_endpoint = staging


def initializeGlobus(sites: dict[str, SiteConfiguration], config: "ManagerConfig") -> None:
    """Install collection routes and credential settings without authenticating.

    sites maps site names to SiteConfiguration objects. config is the
    ManagerConfig containing the user site directory, personal staging
    settings, and credentials for the two live transfer backends. Replace
    the shared collection configuration and backend settings, and return None.
    """
    from .globus_api_implementations import direct, iri as iri_transfer

    directory = config.site_configuration_directory
    configureCollections(sites, config.globus_personal_endpoint,
                         site_directory=Path(directory) if directory is not None else None)
    settings = config.implementations
    direct.initialize(settings.globus.token_path, settings.globus.client_id)
    iri_transfer.initialize(settings.iri.transferapi_key_path)


def _collectionRoutes() -> dict[str, tuple[GlobusFilesystem, ...]]:
    """Return the shared mapping from lowercase machine names to GlobusFilesystem tuples.

    Load the bundled collection configuration on first use if setup has yet to run.
    """
    if _machine_routes is None:
        configureCollections(getPackagedSiteConfigurations())
    return _machine_routes


def listSpecialGlobusEndpoints() -> list[str]:
    """Return the configured Globus alias names in sorted order."""
    _collectionRoutes()
    return sorted(special_globus_endpoints)


def replaceSpecialGlobusEndpoint(endpoint: str) -> str:
    """Expand a case-insensitive endpoint alias to its collection UUID string.

    endpoint is an alias or a collection ID string. Return it lowercased when
    it matches no configured alias.
    """
    _collectionRoutes()
    key = endpoint.lower()
    return special_globus_endpoints.get(key, key)


def getPersonalStagingConfiguration() -> dict[str, str]:
    """Return a copy of the configured personal endpoint as a dictionary of strings.

    endpoint_uuid identifies the personal collection. staging_directory_local
    is its staging root on the manager host. staging_directory_globus is the
    root as seen by Globus. Raise RuntimeError if staging is unconfigured.
    """
    if globus_personal_endpoint is None:
        raise RuntimeError("Globus file transfers require globus_personal_endpoint in the manager configuration")
    return globus_personal_endpoint.copy()


def resolveTransferImplementation(api_impl: str | None = None) -> str:
    """Resolve a service-level transfer route without authenticating.

    api_impl is a case-insensitive route name ('globus', 'iri', or 'spoof'),
    or None to infer the sole live route. Return the lowercase route name.
    SPOOF mode overrides explicit choices. An unavailable or ambiguous choice
    raises ValueError.
    """
    from .globus_api_implementations import iri as iri_transfer

    if manager_globals.spoof_enabled:
        return "spoof"
    if api_impl is not None and not isinstance(api_impl, str):
        raise ValueError("Globus transfer implementation must be a string")
    api_impl = api_impl.lower() if api_impl is not None else None
    if api_impl == "spoof":
        return "spoof"
    if api_impl is None:
        if iri_transfer.isConfigured():
            raise ValueError("Multiple Globus transfer implementations are available. Specify api_impl='globus' or 'iri'.")
        return "globus"
    if api_impl == "globus" or (api_impl == "iri" and iri_transfer.isConfigured()):
        return api_impl
    if api_impl == "iri":
        raise ValueError("IRI transfers require implementations.iri.transferapi_key_path in the manager configuration")
    raise ValueError(f"Unknown Globus transfer implementation {api_impl!r}")


def _routeTransfer(operation: Callable, *, name: str | None = None,
                   default_api_impl: str | None = None) -> Callable:
    """Expose operation with an api_impl selector and inject its selected backend.

    operation is a callable taking a backend module followed by its public
    arguments. name overrides the public function name when supplied.
    default_api_impl is the route name used when callers omit api_impl, or
    None to infer the route. Return a callable that dispatches to a backend
    method or the shared operation and returns its result unchanged.
    """
    operation_name = name or operation.__name__
    original = signature(operation)
    parameters = list(original.parameters.values())[1:]

    @wraps(operation)
    def invoke(*args, api_impl: str | None = default_api_impl, **kwargs):
        """Call the operation through the given transfer route.

        Forward positional args and keyword kwargs to the selected operation.
        api_impl is a route name or None for automatic selection. Return the
        operation's result unchanged.
        """
        from .globus_api_implementations import direct, iri, spoof

        route = resolveTransferImplementation(api_impl)
        backend = {"globus": direct, "iri": iri, "spoof": spoof}[route]
        implementation = getattr(backend, operation_name, None)
        if implementation is not None:
            return implementation(*args, **kwargs)
        return operation(backend, *args, **kwargs)

    invoke.__name__ = operation_name
    invoke.__signature__ = original.replace(parameters=[
        *parameters, Parameter("api_impl", Parameter.KEYWORD_ONLY, default=default_api_impl, annotation=str | None),
    ])
    return invoke


# Collection file operations have historically used direct Globus by default.
_routeCollectionOperation = partial(_routeTransfer, default_api_impl="globus")


def _getTransferSubmissionId(backend) -> str | None:
    """Return None when the selected backend module supplies no submission ID method."""
    return None


_allocateTransferSubmissionId = _routeTransfer(_getTransferSubmissionId, name="getTransferSubmissionId")


def getTransferSubmissionId(api_impl: str) -> str | None:
    """Allocate an ID for retrying the same transfer submission through api_impl.

    api_impl is the selected transfer route name. Return the provider-issued
    submission ID string, or None if the route uses label-based recovery alone.
    """
    return _allocateTransferSubmissionId(api_impl=api_impl)


@_routeTransfer
def globusTransferStatus(backend, transfer_id: str) -> str:
    """Return a provider status string such as 'ACTIVE' for a submitted transfer.

    transfer_id is the provider-assigned task ID. api_impl selects the transfer
    route or is None for automatic selection. Dispatch passes its backend module
    to the shared fallback when the route has no status method.
    """
    raise NotImplementedError("The selected route does not support transfer polling")


@_routeTransfer
def cancelGlobusTransfer(backend, transfer_id: str) -> None:
    """Request cancellation of a submitted transfer and return None.

    transfer_id is the provider-assigned task ID. api_impl selects the transfer
    route or is None for automatic selection. Dispatch passes its backend module
    to the shared fallback when the route has no cancellation method.
    """
    raise NotImplementedError("The selected route does not support transfer cancellation")


def _findTransferByLabel(operation: Callable, label: str) -> str | None:
    """Look up a transfer task by its exact label string.

    operation is the backend callable that accepts an SDK method name and its
    arguments and returns the response. Return the unique task ID string or
    None if there is no exact match.
    """
    tasks = list(operation("task_list", filter=f"label:={label}", limit=1000))
    if len(tasks) > 1:
        raise RuntimeError(f"Multiple Globus tasks use submission label {label!r}")
    return tasks[0]["task_id"] if tasks else None


@_routeTransfer
def findGlobusTransferByLabel(backend, label: str) -> str | None:
    """Find the unique task ID string for an exact transfer label, or None if absent.

    label is the string stored at submission. api_impl selects the transfer
    route or is None for automatic selection. Dispatch passes its backend module
    to the shared fallback when the route has no label lookup method.
    """
    raise NotImplementedError("The selected route does not support transfer lookup")


findGlobusTransfersByLabel = findGlobusTransferByLabel


def _absolute_remote_path(remote_path: str) -> pathlib.PurePosixPath:
    """Return remote_path as an absolute PurePosixPath without filesystem access.

    remote_path is a remote path string. Reject relative paths, tilde characters,
    and parent traversal components.
    """
    if "~" in str(remote_path):
        raise ValueError("Paths containing '~' are not supported; use an explicit path")
    path = pathlib.PurePosixPath(remote_path)
    if not path.is_absolute() or ".." in path.parts:
        raise ValueError(f"Remote paths must be absolute and contain no '..': {remote_path!r}")
    return path


def getRemoteGlobusLocation(machine: str, remote_filesystem_path: str) -> tuple[str, str]:
    """Translate an absolute machine path to a Globus endpoint tag/UUID and path.

    machine is the configured machine name. remote_filesystem_path is an
    absolute path in its filesystem namespace. Return two strings, the endpoint
    tag or UUID and the translated Globus path, using the longest matching
    configured filesystem root.
    """
    machine = machine.lower()
    path = _absolute_remote_path(remote_filesystem_path)
    matches = [(len(root.parts), route.endpoint,
                str(pathlib.PurePosixPath(route.globus_root) / path.relative_to(root)))
               for route in _collectionRoutes().get(machine, ()) for name in route.filesystem_roots
               if path.is_relative_to(root := pathlib.PurePosixPath(name))]
    if not matches:
        raise ValueError(f"No Globus endpoint is configured for {machine}:{path}")
    longest_root = max(length for length, _, _ in matches)
    locations = {(replaceSpecialGlobusEndpoint(endpoint), globus_path): (endpoint, globus_path)
                 for length, endpoint, globus_path in reversed(matches) if length == longest_root}
    if len(locations) != 1:
        raise ValueError(f"Ambiguous filesystem-to-Globus routes for machine {machine!r} and path {path!s}")
    return next(iter(locations.values()))


@_routeCollectionOperation
def pathStatGlobus(backend, machine: str, remote_path: str, dereference=True) -> dict:
    """Return metadata for an absolute filesystem path through Globus.

    machine is the configured machine name. remote_path is an absolute path
    in its filesystem namespace. dereference follows symlinks by default.
    Globus cannot report metadata for the link itself when dereference is false.
    api_impl selects the transfer route, defaulting to 'globus'. Dispatch
    passes its backend module to the fallback if the route lacks this method.
    Return a dictionary with type (file type string), size (bytes), permissions
    (octal string), user (owner name), group (group name), and last_modified
    (ISO 8601 UTC timestamp). Permissions, owner, group, and timestamp can be
    None when absent in the provider response.
    """
    raise NotImplementedError("The selected route does not support Globus file metadata")


@_routeCollectionOperation
def pathTypeGlobus(backend, machine: str, remote_path: str) -> str:
    """Describe the file type of an absolute machine filesystem path.

    machine is the configured machine name and remote_path is the path string.
    api_impl selects the transfer route, defaulting to 'globus'. Dispatch
    passes its backend module to the fallback if the route lacks this method.
    Return a file-type string such as 'regular file' or 'directory', or
    'cannot open: No such file or directory' when the path is missing.
    """
    raise NotImplementedError("The selected route does not support Globus file types")


@_routeCollectionOperation
def remoteLsGlobus(backend, machine: str, remote_path: str) -> list[str]:
    """List the immediate child names of a machine directory, including hidden entries.

    machine is the configured machine name. remote_path is the absolute
    directory path in its filesystem namespace. api_impl selects the transfer
    route, defaulting to 'globus'. Dispatch passes its backend module to the
    fallback if the route lacks this method. Return a list of child name strings.
    """
    raise NotImplementedError("The selected route does not support Globus directory listings")


@_routeCollectionOperation
def remoteMkdirGlobus(backend, machine: str, remote_path: str, create_parents=True, allow_unsafe=False) -> None:
    """Create a directory through Globus and return None on success.

    machine is the configured machine name and remote_path is the absolute
    directory path in its filesystem namespace. create_parents=True permits
    creating missing ancestors. allow_unsafe=True permits writes outside the
    configured sandbox. api_impl selects the route, defaulting to 'globus'.
    Dispatch passes its backend module to the fallback if the route lacks this
    method.
    """
    raise NotImplementedError("The selected route does not support Globus directory creation")


def _file_transfer_location(machine, remote_path, remote_path_type, remote_endpoint):
    """Resolve a file operation to its Globus collection and path.

    machine is the configured machine name and remote_path is the absolute file
    path string. remote_path_type selects its namespace ('filesystem' or
    'globus'). In Globus mode, remote_endpoint is a collection UUID or alias
    to disambiguate the route. Each collection has its own path namespace, so
    two collections can expose the same physical file at different Globus paths.
    When their path prefixes overlap, the path alone cannot identify which
    collection to use. If remote_endpoint is None in Globus mode, exactly one
    collection must match the machine and path. Zero or multiple matches raise
    ValueError. In filesystem mode, remote_endpoint must be None.
    Return two strings, the endpoint tag or UUID and the Globus path.
    """
    if remote_path_type == "filesystem":
        if remote_endpoint is not None:
            raise ValueError("remote_endpoint is only needed with remote_path_type='globus'")
        return getRemoteGlobusLocation(machine, remote_path)
    if remote_path_type != "globus":
        raise ValueError("remote_path_type must be 'filesystem' or 'globus'")
    globus_path = _absolute_remote_path(remote_path)
    endpoints = {
        replaceSpecialGlobusEndpoint(route.endpoint)
        for route in _collectionRoutes().get(machine.lower(), ())
        if globus_path.is_relative_to(pathlib.PurePosixPath(route.globus_root))
    }
    if remote_endpoint is not None:
        endpoint_uuid = replaceSpecialGlobusEndpoint(remote_endpoint)
        if endpoint_uuid not in endpoints:
            raise ValueError(f"Endpoint {remote_endpoint!r} has no configured Globus route for {machine}:{globus_path}")
        return endpoint_uuid, str(globus_path)
    if len(endpoints) != 1:
        raise ValueError(
            f"Expected one Globus endpoint for {machine}:{globus_path}; found {len(endpoints)}. "
            "Specify remote_endpoint with its collection UUID or endpoint tag."
        )
    return endpoints.pop(), str(globus_path)


def _staging_globus_path(local_filesystem_path: Path, staging: dict[str, str]) -> str | None:
    """Translate a manager-host path into the personal collection namespace.

    local_filesystem_path is the local Path. staging is the personal endpoint
    dictionary with the local and Globus staging roots. Resolve local symlinks
    and return a Globus path string, or None if the path resolves outside staging.
    """
    staging_local = Path(getAbsoluteLocalPath(staging["staging_directory_local"]))
    local_path = Path(getAbsoluteLocalPath(local_filesystem_path))
    try:
        relative_path = local_path.relative_to(staging_local)
    except ValueError:
        return None
    return str(_absolute_remote_path(staging["staging_directory_globus"]) / relative_path)


def createGlobusStagingDirectory() -> tuple[Path, str]:
    """Create a unique directory inside the personal endpoint's staging area.

    Create the local staging root if needed. Return the new directory's local
    Path and its corresponding Globus path string. The caller owns the directory
    and must remove it after the transfer finishes.
    """
    staging = getPersonalStagingConfiguration()
    staging_local = Path(getAbsoluteLocalPath(staging["staging_directory_local"]))
    staging_globus = _absolute_remote_path(staging["staging_directory_globus"])
    staging_local.mkdir(parents=True, exist_ok=True)
    temporary_directory = staging_local / f".amsc-globus-{uuid.uuid4().hex}"
    temporary_directory.mkdir()
    return temporary_directory, str(
        staging_globus
        / temporary_directory.relative_to(staging_local)
    )


@_routeTransfer
def uploadFileGlobus(backend, machine: str, remote_path: str, local_filesystem_path: str, *,
                     remote_path_type: Literal["filesystem", "globus"] = "filesystem",
                     remote_endpoint: str | None = None) -> str:
    """Upload a local file, blocking until the personal-endpoint transfer finishes.

    machine is the configured destination machine. local_filesystem_path
    names the source file on the manager host. remote_path names the destination
    file in the 'filesystem' or 'globus' namespace selected by remote_path_type.
    In Globus mode, remote_endpoint can specify a collection UUID or alias to
    resolve ambiguity. None selects the collection automatically.

    api_impl selects the transfer route or is None for automatic selection.
    Dispatch supplies its backend module for submission and polling. Local
    staging handles filename changes and the destination must be sandboxed.
    Return the provider task ID string after the transfer succeeds.
    """
    source_filesystem_path = Path(getAbsoluteLocalPath(local_filesystem_path))
    if not source_filesystem_path.is_file():
        raise ValueError(f"Local upload source is not a file: {local_filesystem_path!r}")
    remote_endpoint, remote_globus_path = _file_transfer_location(
        machine, remote_path, remote_path_type, remote_endpoint
    )
    safe = checkSafeGlobusPath(remote_endpoint, remote_globus_path, machine=machine)
    if not safe:
        raise Exception(f"Attempting to copy data to a disallowed location on {machine}")

    staging = getPersonalStagingConfiguration()
    remote_globus_file = pathlib.PurePosixPath(remote_globus_path)
    remote_filename = remote_globus_file.name
    if not remote_filename:
        raise ValueError(f"Remote upload path must name a file: {remote_path!r}")

    staged_globus_path = _staging_globus_path(source_filesystem_path, staging)
    temporary_directory = None
    if staged_globus_path is None or source_filesystem_path.name != remote_filename:
        temporary_directory, staging_globus_directory = createGlobusStagingDirectory()
        staged_globus_path = str(pathlib.PurePosixPath(staging_globus_directory) / remote_filename)
        shutil.copy2(source_filesystem_path, temporary_directory / remote_filename)

    try:
        return _copyGlobus(
            backend, remote_endpoint, f"{remote_globus_file.parent}/", "personal", staged_globus_path,
            allow_unsafe=True, block_until_complete=True,
            label="AmSC job manager file upload", source_is_file=True,
        )
    finally:
        if temporary_directory is not None:
            shutil.rmtree(temporary_directory, ignore_errors=True)


@_routeTransfer
def downloadFileGlobus(backend, machine: str, local_filesystem_path: str, remote_path: str, *,
                       remote_path_type: Literal["filesystem", "globus"] = "filesystem",
                       remote_endpoint: str | None = None, allow_unsafe=False) -> str:
    """Download through the personal endpoint, blocking until the file is local.

    machine is the configured source machine. remote_path names the source
    file in the 'filesystem' or 'globus' namespace selected by remote_path_type.
    In Globus mode, remote_endpoint can specify a collection UUID or alias to
    resolve ambiguity. None selects the collection automatically.

    local_filesystem_path names the destination file or an existing directory
    on the manager host. A local sandbox, /tmp, and personal staging permit
    writes by default. allow_unsafe=True permits another final local destination.
    api_impl selects the transfer route or is None for automatic selection.
    Dispatch supplies its backend module for submission and polling. Return the
    final local filename as a string once the transfer and any local staging copy finish.
    """
    from .api_general import isDirectory

    output_filesystem_path = Path(getAbsoluteLocalPath(local_filesystem_path))
    staging = getPersonalStagingConfiguration()
    if isDirectory("local", str(output_filesystem_path), check_exists=True, api_impl="exec"):
        output_filesystem_path /= pathlib.PurePosixPath(remote_path).name
    output_filesystem_path = output_filesystem_path.resolve()
    staged_globus_path = _staging_globus_path(output_filesystem_path, staging)
    if staged_globus_path is None and not allow_unsafe and not checkSafePath(
        "local", output_filesystem_path
    ):
        raise ValueError(
            f"Local download destination is outside the configured local sandbox, /tmp, and staging directory: "
            f"{local_filesystem_path!r}"
        )
    remote_endpoint, remote_globus_path = _file_transfer_location(
        machine, remote_path, remote_path_type, remote_endpoint
    )

    remote_globus_file = pathlib.PurePosixPath(remote_globus_path)
    remote_filename = remote_globus_file.name
    if not remote_filename:
        raise ValueError(f"Remote download path must name a file: {remote_path!r}")
    output_filesystem_path.parent.mkdir(parents=True, exist_ok=True)

    temporary_directory = None
    if staged_globus_path is not None and output_filesystem_path.name == remote_filename:
        staging_destination_globus_path = str(pathlib.PurePosixPath(staged_globus_path).parent)
    else:
        temporary_directory, staging_destination_globus_path = createGlobusStagingDirectory()

    try:
        _copyGlobus(
            backend, "personal", f"{staging_destination_globus_path}/", remote_endpoint, remote_globus_path,
            allow_unsafe=True, block_until_complete=True,
            label="AmSC job manager file download",
        )
        if temporary_directory is not None:
            downloaded_file = temporary_directory / remote_filename
            if _staging_globus_path(output_filesystem_path, staging) is not None:
                shutil.move(downloaded_file, output_filesystem_path)
            else:
                shutil.copy2(downloaded_file, output_filesystem_path)
        return str(output_filesystem_path)
    finally:
        if temporary_directory is not None:
            shutil.rmtree(temporary_directory, ignore_errors=True)


def _resolve_globus_endpoint(endpoint: str, globus_path: str) -> str:
    """Return the Globus collection ID to use for a path on an endpoint.

    Args:
        endpoint: A collection UUID, a configured endpoint tag (such as
            ``"dtn"``), or a configured machine name. Matching is case-insensitive.
        globus_path: An absolute path in the Globus collection's namespace.
            It is used only when ``endpoint`` is a machine name, to find the
            configured collection whose Globus root contains the path. It is
            not a path on the machine's filesystem and is never translated.

    Returns:
        The collection UUID for a configured tag or for the machine's single
        matching collection. A supplied UUID (or any other unrecognized
        endpoint string) is returned lowercased, without validation.

    Raises:
        ValueError: When ``endpoint`` is a machine name and ``globus_path``
            is invalid or matches zero or multiple configured collections.
    """
    endpoint = endpoint.lower()
    if endpoint in special_globus_endpoints:
        return replaceSpecialGlobusEndpoint(endpoint)
    if endpoint in _collectionRoutes():
        try:
            return _file_transfer_location(endpoint, globus_path, "globus", None)[0]
        except ValueError as exc:
            raise ValueError(f"Cannot resolve machine tag {endpoint!r} for Globus path {globus_path!r}; use a collection UUID or endpoint tag instead") from exc
    return endpoint


def _resolve_transfer_path(endpoint: str, path: str, path_type: str) -> tuple[str, str]:
    """Resolve one side of a transfer to a collection and its Globus path.

    Args:
        endpoint: A machine name, configured endpoint tag, or collection UUID.
            A machine name selects a collection using the path; a tag or UUID
            selects that collection directly. Matching is case-insensitive.
        path: An absolute path without ``..`` components or ``~``. Its namespace
            is specified by ``path_type``.
        path_type: ``"globus"`` if ``path`` is already visible on the Globus
            collection, or ``"filesystem"`` if it is a machine filesystem
            path. Personal endpoint paths must be within the configured staging
            root in the selected namespace.

    Returns:
        A ``(collection_id, globus_path)`` tuple of strings. The first value
        is normally a collection UUID; with ``path_type="globus"``, an unknown
        endpoint string is returned lowercased without validation. A Globus
        path stays in that namespace. A filesystem path is translated using
        the configured route with the longest matching filesystem root.

    Raises:
        ValueError: The path or path type is invalid, a personal endpoint path
            is outside staging, or a filesystem route is missing or ambiguous.
    """
    if path_type not in {"filesystem", "globus"}:
        raise ValueError("path type must be 'filesystem' or 'globus'")

    validated_path = _absolute_remote_path(path)
    endpoint = endpoint.lower()
    personal_uuid = special_globus_endpoints.get("personal")
    if endpoint == "personal" and personal_uuid is None:
        raise ValueError("Personal Globus endpoint is not configured")
    if personal_uuid is not None and replaceSpecialGlobusEndpoint(endpoint).lower() == personal_uuid.lower():
        staging = getPersonalStagingConfiguration()
        if path_type == "globus":
            staging_root = _absolute_remote_path(staging["staging_directory_globus"])
            if not validated_path.is_relative_to(staging_root):
                raise ValueError(f"Personal Globus path is outside the staging directory: {path!r}")
            return personal_uuid.lower(), str(validated_path)
        globus_path = _staging_globus_path(Path(path), staging)
        if globus_path is None:
            raise ValueError(f"Personal filesystem path is outside the staging directory: {path!r}")
        return personal_uuid.lower(), globus_path

    if path_type == "globus":
        globus_path = str(validated_path)
        collection = _resolve_globus_endpoint(endpoint, globus_path)
        if personal_uuid is not None and collection == personal_uuid.lower():
            return _resolve_transfer_path("personal", globus_path, "globus")
        return collection, globus_path

    filesystem_path = validated_path
    machines = _collectionRoutes().keys()
    machine_endpoint = endpoint in machines
    collection = None if machine_endpoint else replaceSpecialGlobusEndpoint(endpoint)
    matches = []
    for machine in ([endpoint] if machine_endpoint else machines):
        for route in _collectionRoutes().get(machine, ()):
            route_collection = replaceSpecialGlobusEndpoint(route.endpoint)
            if collection is not None and route_collection != collection:
                continue
            for root_name in route.filesystem_roots:
                root = pathlib.PurePosixPath(root_name)
                if filesystem_path.is_relative_to(root):
                    globus_path = str(pathlib.PurePosixPath(route.globus_root) / filesystem_path.relative_to(root))
                    matches.append((len(root.parts), route_collection, globus_path))
    if not matches:
        raise ValueError(f"No configured filesystem-to-Globus route for endpoint {endpoint!r} and path {path!r}")
    longest_root = max(length for length, _, _ in matches)
    locations = {(route_collection, globus_path) for length, route_collection, globus_path in matches if length == longest_root}
    if len(locations) != 1:
        raise ValueError(f"Ambiguous filesystem-to-Globus routes for endpoint {endpoint!r} and path {path!r}")
    collection, globus_path = locations.pop()
    if personal_uuid is not None and collection == personal_uuid.lower():
        return _resolve_transfer_path("personal", globus_path, "globus")
    return collection, globus_path


def checkSafeGlobusPath(endpoint: str, destination_globus_path: str, *, machine=None) -> bool:
    """Decide whether a write to a Globus path is allowed by configured sandboxes.

    endpoint is a destination collection UUID, endpoint alias, or configured
    machine name. destination_globus_path is absolute in the collection's
    namespace. machine limits the check to that machine's sandbox directories,
    or is None to check all machines mapped to the collection.

    Return True for paths inside an applicable sandbox, personal staging paths
    checked without a machine, or unknown collections checked without a machine.
    Return False for other destinations. Checking a registered sandbox may
    authenticate and ask to create missing directories on first use.
    """
    from .api_general import checkSafeDestinationPaths

    endpoint_uuid = _resolve_globus_endpoint(endpoint, destination_globus_path)
    destination = _absolute_remote_path(destination_globus_path)
    known_endpoint = machine is not None
    if machine is None and endpoint_uuid == special_globus_endpoints.get("personal"):
        staging = getPersonalStagingConfiguration()
        return destination.is_relative_to(_absolute_remote_path(staging["staging_directory_globus"]))

    for target, routes in _collectionRoutes().items():
        if machine is not None and target != machine.lower():
            continue
        matching = [route for route in routes if replaceSpecialGlobusEndpoint(route.endpoint) == endpoint_uuid]
        if not matching:
            continue
        known_endpoint = True
        sandbox_roots = manager_globals.getSandboxDirs(target).get(target, [])
        if not sandbox_roots:
            continue
        # Map both the destination aliases and the sandbox roots so the
        # general API can authorize the write using the machine's filesystem.
        paths = [
            str(pathlib.PurePosixPath(filesystem_root) / destination.relative_to(root))
            for route in matching
            if destination.is_relative_to(root := _absolute_remote_path(route.globus_root))
            for filesystem_root in route.filesystem_roots
        ]
        matching_sandbox_roots = []
        for sandbox_root in sandbox_roots:
            try:
                sandbox_endpoint, sandbox_path = getRemoteGlobusLocation(target, sandbox_root)
            except ValueError:
                continue
            if (replaceSpecialGlobusEndpoint(sandbox_endpoint) == endpoint_uuid
                    and destination.is_relative_to(_absolute_remote_path(sandbox_path))):
                matching_sandbox_roots.append(sandbox_root)
        if checkSafeDestinationPaths(target, paths, matching_sandbox_roots=matching_sandbox_roots):
            return True
    return not known_endpoint


@_routeTransfer
def globusCopy(backend, dest_endpoint: str, dest_path: str,
               source_endpoint: str, source_path: str,
               allow_unsafe=False,
               block_until_complete=False,
               label: str | None = None, *,
               source_path_type: Literal["filesystem", "globus"] = "globus",
               dest_path_type: Literal["filesystem", "globus"] = "globus",
               submission_id: str | None = None) -> str:
    """Submit a transfer between two collections and return its task ID string.

    dest_endpoint and source_endpoint are collection UUIDs, endpoint aliases,
    or machine names. dest_path is the destination directory. source_path is
    a source file or directory. dest_path_type and source_path_type select
    their respective namespaces ('globus' by default, or 'filesystem' for a
    configured filesystem mapping). A file keeps its name, and a directory
    contributes its contents. Personal endpoint paths must be within staging.

    allow_unsafe=True skips the destination sandbox check. With
    block_until_complete=True, live routes poll every 20 seconds while the task
    is active and return the ID after success. label optionally names the task for lookup.
    submission_id is an optional provider-issued ID to reuse on a retry.
    api_impl selects the public transfer route. Dispatch passes the selected
    backend module to the shared function for submission and polling.
    """
    return _copyGlobus(
        backend, dest_endpoint, dest_path, source_endpoint, source_path, allow_unsafe,
        block_until_complete, label, source_path_type=source_path_type,
        dest_path_type=dest_path_type, submission_id=submission_id,
    )


def _copyGlobus(backend, dest_endpoint: str, dest_path: str,
               source_endpoint: str, source_path: str,
               allow_unsafe=False,
               block_until_complete=False,
               label: str | None = None, *,
               source_path_type: Literal["filesystem", "globus"] = "globus",
               dest_path_type: Literal["filesystem", "globus"] = "globus",
               submission_id: str | None = None, source_is_file: bool = False) -> str:
    """Resolve, sandbox, and submit a copy using the selected backend module.

    Endpoints, paths, path types, allow_unsafe, block_until_complete, label,
    and submission_id have the same meaning as in globusCopy. source_is_file
    indicates that the upload helper already verified the source is a file.
    Return the provider task ID string.
    """
    destination_uuid, dest_globus_path = _resolve_transfer_path(dest_endpoint, dest_path, dest_path_type)
    source_uuid, source_globus_path = _resolve_transfer_path(source_endpoint, source_path, source_path_type)
    dest_globus_path = dest_globus_path.rstrip("/") + "/"
    wfapiLog(f"Initiating globus copy from {source_uuid}:{source_globus_path} to {destination_uuid}:{dest_globus_path}")
    machine = dest_endpoint.lower()
    if machine not in _collectionRoutes():
        machine = None
    if not allow_unsafe and not checkSafeGlobusPath(destination_uuid, dest_globus_path, machine=machine):
        raise Exception(f"Attempting to copy data to a disallowed Globus location on {dest_endpoint}")

    transfer_id = backend.submitTransfer(
        source_uuid=source_uuid, source_path=source_globus_path,
        destination_uuid=destination_uuid, destination_path=dest_globus_path,
        label=label or "AmSC Job Manager transfer", submission_id=submission_id,
        source_is_file=source_is_file,
    )
    if block_until_complete:
        while (status := backend.globusTransferStatus(transfer_id)) == "ACTIVE":
            wfapiLog(".", end="", flush=True)
            time.sleep(20)
        wfapiLog(status)
        if status != "SUCCEEDED":
            raise RuntimeError(f"Globus transfer {transfer_id} finished with status {status}")
    return transfer_id
