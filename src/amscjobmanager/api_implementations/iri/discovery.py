"""Discover and cache IRI implementation configuration.

Compute systems, filesystems and mounts are discovered through the public
IRI resource-list query. Queue and Globus discovery are not implemented yet. Cache files
contain configuration and resource metadata, not authentication credentials.

Example:

    discoverImplementation(
        "esnet", "https://iri-dev.ppg.es.net/api/v2#/", "/path/to/iri-cache",
        api_version=2, token_path="/path/to/project-pat.json", token_type="amsc_pat",
    )

Use refresh=True to replace cached configuration after a fresh discovery.
A cache miss requires an authenticated implementation client, or token_path
and token_type arguments to create one. Cache hits do not authenticate.

The manager configuration supplies credentials and the site configuration
directory. For a new provider, pass the API URL and version to discovery.
Site definitions separate the operational IRI payload from discovery
metadata such as resource responses and the sections discovered.
"""

import os
import re
import tempfile
from pathlib import Path, PurePosixPath
from urllib.parse import quote, urljoin, urlsplit, urlunsplit

from ...logging import wfapiLog, wfapiUserQuery
from ...site_configuration import SiteConfiguration, loadSiteConfigurations

from .config import IRI_IMPLEMENTATIONS, buildMachineIndex, registerImplementation, registerSiteDefinitions
from .configuration_models import DiscoveredImplementation


def _discovery_location(name: str, api_url: str, cache_directory: str | Path):
    name = name.lower()
    if not re.fullmatch(r"[a-z][a-z0-9_-]*", name):
        raise ValueError("Implementation tags must start with a letter and contain only letters, digits, '-' or '_'")
    url = urlsplit(api_url)
    if url.scheme not in {"https", "http"} or not url.netloc or url.username or url.password or url.query:
        raise ValueError("IRI API URL must be an HTTP(S) URL without credentials or query parameters")
    # Swagger fragments such as '#/' do not form part of the REST API root.
    api_base = urlunsplit((url.scheme, url.netloc, url.path.rstrip("/"), "", ""))
    if not str(cache_directory).strip():
        raise ValueError("An IRI configuration cache directory is required")
    if "~" in str(cache_directory):
        raise ValueError("Cache paths containing '~' are not supported")
    return name, api_base, Path(cache_directory) / f"{name}.json"


def loadCachedImplementation(
    name: str, api_url: str | None = None, cache_directory: str | Path | None = None,
    *, api_version: int | None = None,
) -> dict | None:
    """Load and register a cache entry, or return None if none exists.

    Invalid, mismatched, and unsupported-version entries fail explicitly;
    they do not silently replace working configuration or trigger network I/O.
    Defaults to the configured cache directory and cached API URL. Explicit
    URL/version arguments constrain the cache; packaged defaults do not.
    """
    if cache_directory is None:
        from .state import getConfigurationCacheDirectory

        cache_directory = getConfigurationCacheDirectory()
    name = name.lower()
    if not re.fullmatch(r"[a-z][a-z0-9_-]*", name):
        raise ValueError("Implementation tags must start with a letter and contain only letters, digits, '-' or '_'")
    if "~" in str(cache_directory):
        raise ValueError("Cache paths containing '~' are not supported")
    cache_path = Path(cache_directory) / f"{name}.json"
    if not cache_path.exists():
        return None
    cache = SiteConfiguration.fromFile(cache_path)
    configuration = cache.configuration
    if not isinstance(configuration, DiscoveredImplementation):
        raise ValueError(f"Site configuration {str(cache_path)!r} does not define an IRI provider")
    if api_url is None:
        api_url = configuration.api_base
    name, api_base, cache_path = _discovery_location(name, api_url, cache_directory)
    if cache.name != name or configuration.api_base.rstrip("/") != api_base:
        raise ValueError(f"IRI configuration cache {str(cache_path)!r} belongs to a different implementation or API URL; use refresh=True to replace it")
    definition = configuration.model_dump(exclude={"api_implementation"})
    definition["api_base"] = api_base
    if api_version is not None and (type(api_version) is not int or api_version != definition["api_version"]):
        raise ValueError(f"API version for {name!r} conflicts with its cached configuration")
    registerImplementation(name, definition)
    return definition


def loadCachedImplementations(cache_directory: str | Path | None = None) -> None:
    """Validate and register every provider JSON cache in the given directory.

    Defaults to the directory configured during workflow setup. A missing
    directory is an empty cache. Invalid entries fail explicitly
    with their filename; loading performs no authentication or API requests.
    """
    if cache_directory is None:
        from .state import getConfigurationCacheDirectory

        cache_directory = getConfigurationCacheDirectory()
    if "~" in str(cache_directory):
        raise ValueError("Cache paths containing '~' are not supported")
    registerSiteDefinitions(loadSiteConfigurations(Path(cache_directory)))


def _linked_resources(resource: dict, relation: str, inventory: dict) -> list[dict]:
    """Resolve advertised topology links against the queried resource inventory."""
    links = resource.get("_links", {}).get(relation, [])
    if isinstance(links, dict):
        links = [links]
    linked = []
    for link in links:
        href = urljoin(resource.get("self_uri", ""), link["href"])
        if href not in inventory:
            raise ValueError(f"Resource {resource['id']!r} links to an unknown resource through {relation}: {href}")
        linked.append(inventory[href])
    return linked


def _mount_path_root(mount_path: str) -> str:
    """Ask the user to confirm an inferred routing root or supply one.

    Whole-component {user_id} and {project_id} placeholders delimit the fixed
    POSIX prefix. Literal absolute paths can be used in full. Unrecognized
    syntax requires a user-supplied root instead of a guessed mapping.
    The selected root is persisted with the discovered configuration.
    """
    path = PurePosixPath(mount_path)
    root = []
    templated = False
    understood = path.is_absolute() and ".." not in path.parts and "~" not in mount_path
    for part in path.parts:
        if "{" in part or "}" in part:
            if part not in {"{user_id}", "{project_id}"}:
                understood = False
            templated = True
        if not templated:
            root.append(part)
    if templated and len(root) <= 1:
        understood = False
    try:
        if understood:
            inferred = str(PurePosixPath(*root))
            while True:
                answer = wfapiUserQuery("IRI discovery", f"Mount path {mount_path!r}: use filesystem root {inferred!r}? [y/n]: ").strip().lower()
                if answer in {"y", "yes"}:
                    return inferred
                if answer in {"n", "no"}:
                    break
                wfapiLog("Please answer yes or no.")
        else:
            wfapiLog(f"Could not infer a filesystem root from mount path {mount_path!r}.")
        while True:
            supplied = wfapiUserQuery("IRI discovery", f"Filesystem root for mount path {mount_path!r}: ").strip()
            path = PurePosixPath(supplied)
            if path.is_absolute() and ".." not in path.parts and "{" not in supplied and "}" not in supplied and "~" not in supplied:
                return str(path)
            wfapiLog("Please provide an absolute POSIX root without placeholders, '~', or '..'.")
    except EOFError as exc:
        raise ValueError(
            f"Discovering mount path {mount_path!r} requires interactive root confirmation; "
            "run discovery interactively first to cache the selected root"
        ) from exc


def _query_implementation_configuration(name: str, api_base: str) -> tuple[dict, dict]:
    """Return operational configuration and separate discovery metadata."""
    # Runtime import avoids a cycle while state.py initializes the package.
    from .resources import getResources

    resources = getResources(implementation=name)
    machines = {}
    for resource in resources:
        resource_type = resource["resource_type"]
        if not (
            resource_type in {"urn:doe-iri:resource:compute", "urn:doe-iri:resource:compute:system"}
            or resource_type.startswith("urn:doe-iri:resource:compute:system:")
        ):
            continue
        machine = _machine_name(name, resource)
        if machine in machines:
            raise ValueError(
                f"Compute resources {machines[machine]['iriapi_resource_id']!r} "
                f"and {resource['id']!r} both map to machine {machine!r}"
            )
        machines[machine] = {
            "iriapi_group": resource.get("group"),
            "iriapi_resource_name": resource.get("name"),
            "iriapi_resource_id": resource["id"],
            "mounted_filesystems": [],
        }
    # Keep each mount presentation separate: one filesystem may appear at
    # different roots on different machines, without making those roots aliases.
    inventory = {}
    for resource in resources:
        uri = f"{api_base}/status/resources/{quote(resource['id'], safe='')}"
        inventory[uri] = resource
        if resource.get("self_uri"):
            inventory[resource["self_uri"]] = resource
    filesystems = {}
    for storage in resources:
        if not storage["resource_type"].startswith("urn:doe-iri:resource:storage:system"):
            continue
        for filesystem in _linked_resources(storage, "iri:provides-filesystem", inventory):
            for mount in _linked_resources(filesystem, "iri:has-mount", inventory):
                root = _mount_path_root(mount["attributes"]["mount_path"])
                mount_name = mount["id"]
                definition = {
                    "description": mount.get("description") or filesystem.get("description") or mount.get("name") or mount_name,
                    "storage_resource_paths": [{
                        "filesystem_roots": [root],
                        "resource_name": storage.get("name"),
                        "resource_id": storage["id"],
                    }],
                    "globus_filesystems": [],
                }
                if mount_name in filesystems and filesystems[mount_name] != definition:
                    raise ValueError(f"Mount {mount_name!r} has multiple backing storage resources")
                filesystems[mount_name] = definition
                for compute in _linked_resources(mount, "iri:mounted-on", inventory):
                    for machine in machines.values():
                        if machine["iriapi_resource_id"] == compute["id"] and mount_name not in machine["mounted_filesystems"]:
                            machine["mounted_filesystems"].append(mount_name)
    configuration = {
        **IRI_IMPLEMENTATIONS[name],
        "api_base": api_base,
        "api_version": 2,
        "status_resources_supports_filters": IRI_IMPLEMENTATIONS[name].get("status_resources_supports_filters", True),
        "machines": machines,
        "filesystems": filesystems,
    }
    configuration.pop("discovered_sections", None)
    return configuration, {"discovered_sections": ["compute", "filesystems"], "resources": resources}


def _machine_name(implementation: str, resource: dict) -> str:
    """Confirm a provider-prefixed machine name, or accept a user replacement.

    Suggested names use the resource name (falling back to its ID), lowercase
    letters, and underscores instead of whitespace. Custom names need not keep
    the suggested prefix, but must be lowercase, space-free and not 'local'.
    """
    label = resource.get("name") or resource["id"]
    suggested = f"{implementation}_{'_'.join(label.lower().split())}"
    try:
        if re.fullmatch(r"[a-z0-9][a-z0-9_-]*", suggested):
            while True:
                answer = wfapiUserQuery("IRI discovery", f"Compute resource {label!r} ({resource['id']}): use machine name {suggested!r}? [y/n]: ").strip().lower()
                if answer in {"y", "yes"}:
                    return suggested
                if answer in {"n", "no"}:
                    break
                wfapiLog("Please answer yes or no.")
        else:
            wfapiLog(f"Could not derive a valid machine name from compute resource {label!r}.")
        while True:
            supplied = wfapiUserQuery("IRI discovery", f"Machine name for compute resource {label!r} ({resource['id']}): ").strip()
            if supplied != "local" and re.fullmatch(r"[a-z0-9][a-z0-9_-]*", supplied):
                return supplied
            wfapiLog("Use lowercase letters, digits, underscores or hyphens, starting with a letter or digit; 'local' is reserved.")
    except EOFError as exc:
        raise ValueError(
            f"Discovering compute resource {label!r} requires interactive machine-name confirmation; "
            "run discovery interactively first to cache the selected name"
        ) from exc


def discoverImplementation(
    name: str, api_url: str | None = None, cache_directory: str | Path | None = None, *, refresh: bool = False,
    token_path: str | None = None, token_type: str = "globus",
    api_version: int | None = None,
) -> dict:
    """Load cached configuration or discover and register v2 compute and filesystems.

    After setup, only the implementation name is needed: use its registered
    API definition, configured cache directory and lazily acquired client.
    Explicit connection settings support bootstrapping a provider before setup.
    Cached configuration can be loaded without credentials. This
    discovers compute and filesystem topology, but not queues or Globus routes.
    Mount roots use the provisional {user_id}/{project_id} convention.
    Fresh discovery asks the user to confirm or supply each mount's root;
    machine names are also confirmed, with defaults prefixed by the provider
    tag and whitespace replaced by underscores. Loading cached configuration
    does not prompt again.
    An existing cached or bundled definition can supply omitted api_url and
    api_version. A provider with no definition needs both arguments.
    """
    if cache_directory is None:
        from .state import getConfigurationCacheDirectory

        cache_directory = getConfigurationCacheDirectory()
    name = name.lower()
    previous = IRI_IMPLEMENTATIONS.get(name)
    if not refresh:
        cached = loadCachedImplementation(name, api_url, cache_directory, api_version=api_version)
        if cached is not None:
            return cached
    # A refresh may need the previous URL or version from a user definition.
    if refresh and (api_url is None or (api_version is None and previous is None)):
        previous = loadCachedImplementation(name, cache_directory=cache_directory) or previous
    if previous is not None:
        api_url = previous["api_base"] if api_url is None else api_url
        api_version = previous["api_version"] if api_version is None else api_version
    if api_url is None or api_version is None:
        raise ValueError(f"Discovery for {name!r} requires an API URL and version. "
                         "Supply --api-url and --api-version with the discovery utility.")
    if type(api_version) is not int or api_version not in {1, 2}:
        raise ValueError("IRI API version must be 1 or 2")
    name, api_base, cache_path = _discovery_location(name, api_url, cache_directory)
    if previous is not None and api_version != previous["api_version"]:
        raise ValueError(f"API version for {name!r} conflicts with its registered configuration")
    if api_version != 2:
        raise NotImplementedError(f"Compute discovery requires IRI API v2, not {name!r}'s v1 API")
    # Register only the API root for authentication and implementation-level
    # queries. No machine mapping is needed to bootstrap discovery.
    bootstrap_required = previous is None or previous["api_base"] != api_base
    if bootstrap_required:
        registerImplementation(name, {
            **(previous or {}), "api_base": api_base, "api_version": api_version,
            "machines": (previous or {}).get("machines", {}),
        })
    try:
        if token_path is not None:
            from .state import setupImplementationClient

            setupImplementationClient(name, token_path, token_type)
        definition, metadata = _query_implementation_configuration(name, api_base)
        configuration = DiscoveredImplementation.model_validate({**definition, "api_implementation": "iri"})
        if configuration.api_base.rstrip("/") != api_base:
            raise ValueError("Discovered configuration API root does not match the requested API URL")
        definition = configuration.model_dump(exclude={"api_implementation"})
        definition["api_base"] = api_base
        # Reject conflicting machine routes before replacing the existing cache.
        buildMachineIndex({name: definition})
        cache = SiteConfiguration(
            schema_version=2, name=name, configuration=configuration, metadata=metadata,
        )
        if cache_path.exists():
            cache.globus = SiteConfiguration.fromFile(cache_path).getGlobusConfiguration()
    except Exception:
        if bootstrap_required and previous is not None:
            registerImplementation(name, previous)
        raise
    cache_path.parent.mkdir(parents=True, exist_ok=True)
    temporary_path = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=cache_path.parent,
            prefix=f".{name}-", suffix=".tmp", delete=False,
        ) as handle:
            temporary_path = Path(handle.name)
            handle.write(cache.model_dump_json(indent=2) + "\n")
        os.replace(temporary_path, cache_path)
    finally:
        if temporary_path is not None:
            temporary_path.unlink(missing_ok=True)
    registerImplementation(name, definition)
    return definition
