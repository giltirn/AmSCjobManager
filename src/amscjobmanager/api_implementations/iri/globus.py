"""Globus transfer operations, endpoint routing, and local staging."""

import json
import pathlib
import shutil
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Literal

import globus_sdk

from ... import globals as manager_globals
from ...globals import checkSafePath
from ...local_api import getAbsoluteLocalPath
from ...logging import wfapiLog
from .config import MACHINE_IMPLEMENTATIONS, TRANSFER_API_BASE
from .filesystem import getMountedFilesystems, getUnmountedFilesystemError
from .state import (
    getPersonalStagingConfiguration,
    getTransferToken,
    iri_transfer_client,
    special_globus_endpoints,
    replaceSpecialGlobusEndpoint,
)

def _transfer_get(suburl, params=None):
    token = getTransferToken("iriapi_transfer_base")
    response = iri_transfer_client.get(
        TRANSFER_API_BASE + "/" + suburl,
        headers={"accept": "application/json", "Authorization": f"Bearer {token}"},
        params=params,
        timeout=300,
    )
    if response.status_code != 200:
        raise Exception(
            f"Get operation failed with code {response.status_code} and text "
            f"{response.text} (full response: {response})"
        )
    return json.loads(response.text)


def _transfer_post(suburl, data=None, params=None, files=None, data_is_json=True):
    token = getTransferToken("iriapi_transfer_base")
    response = iri_transfer_client.post(
        TRANSFER_API_BASE + "/" + suburl,
        headers={"accept": "application/json", "Authorization": f"Bearer {token}"},
        json=data if data_is_json else None,
        data=data if not data_is_json else None,
        params=params,
        files=files,
        timeout=300,
    )
    return json.loads(response.text), response.status_code




def globusTransferStatus(transfer_id)-> str:
    """
    Query the status of a Globus transfer with the provided transfer_id
    Returns the status from the following (cf. https://docs.globus.org/api/transfer/task/):
    "ACTIVE"  The task is in progress.
    "INACTIVE" The task has been suspended and will not continue without intervention. Currently, only credential expiration will cause this state.
    "SUCCEEDED"  The task completed successfully.
    "FAILED"  The task or one of its subtasks failed, expired, or was canceled.
    """
    j = _transfer_get(f"movement/transfer/globus/{transfer_id}")
    if j["status"] in {"FAILED", "INACTIVE"}:
        wfapiLog(f"Globus transfer {transfer_id} reported {j['status']}; server response: {json.dumps(j)}")
    return j["status"]

def _globus_operation(operation: str, *args, **kwargs):
    """Execute one direct Globus operation, retrying one authorization challenge.

    operation names a TransferClient method; args/kwargs are passed unchanged.
    Return the SDK response. On a 401/403 with authorization_parameters, obtain
    replacement tokens through interactive login and retry once with a new
    client. Other errors and a second challenge propagate. An authorization
    rejection is safe to retry because the requested operation was not allowed.
    """
    token = getTransferToken("globus_transfer")
    for attempt in range(2):
        client = globus_sdk.TransferClient(authorizer=globus_sdk.AccessTokenAuthorizer(token))
        try:
            return getattr(client, operation)(*args, **kwargs)
        except globus_sdk.TransferAPIError as error:
            body = error.raw_json
            parameters = body.get("authorization_parameters") if isinstance(body, dict) else None
            if attempt or error.http_status not in {401, 403} or not isinstance(parameters, dict):
                raise
            wfapiLog("Globus requires reauthorization for", operation,
                     "— complete the new login using the identity requested by the collection")
            token = getTransferToken("globus_transfer", authorization_parameters=parameters)


def cancelGlobusTransfer(transfer_id: str) -> None:
    """Request cancellation of a transfer task by its Globus task ID."""
    _globus_operation("cancel_task", transfer_id)

def findGlobusTransfersByLabel(label: str) -> str | None:
    """Return the unique Globus task ID bearing an exact task label."""
    tasks = list(_globus_operation("task_list", filter=f"label:={label}", limit=1000))
    if len(tasks) > 1:
        raise RuntimeError(f"Multiple Globus tasks use submission label {label!r}")
    return None if not tasks else tasks[0]["task_id"]

def findGlobusTransferByLabel(label: str) -> str | None:
    """Compatibility wrapper for the singular form of the lookup helper."""
    return findGlobusTransfersByLabel(label)


def _absolute_remote_path(remote_path: str) -> pathlib.PurePosixPath:
    """Validate a remote POSIX path without resolving it on the manager's OS."""
    if "~" in str(remote_path):
        raise ValueError("Paths containing '~' are not supported; use an explicit path")
    path = pathlib.PurePosixPath(remote_path)
    if not path.is_absolute() or ".." in path.parts:
        raise ValueError(f"Remote paths must be absolute and contain no '..': {remote_path!r}")
    return path


def _globusFilesystems(machine: str) -> list[dict]:
    """Return the Globus endpoint and root mappings for a lowercase machine name."""
    from ...api_general import getSlurmGlobusFilesystems

    mappings = [route.model_dump(mode="json") for route in getSlurmGlobusFilesystems().get(machine, ())]
    if machine in MACHINE_IMPLEMENTATIONS:
        mappings.extend(route for filesystem in getMountedFilesystems(machine).values()
                        for route in filesystem.get("globus_filesystems", []))
    return mappings


def getRemoteGlobusLocation(machine: str, remote_filesystem_path: str) -> tuple[str, str]:
    """Translate an absolute machine path to a Globus endpoint tag/UUID and path.

    remote_filesystem_path is visible on the machine, NOT a Globus path.
    Returns (endpoint tag/UUID, Globus-visible path), using the longest
    matching root alias among mounted filesystems. Raises
    ValueError if the path is relative, unmounted, or has no configured route.
    """
    machine = machine.lower()
    path = _absolute_remote_path(remote_filesystem_path)
    matches = [(len(root.parts), route["endpoint"],
                str(pathlib.PurePosixPath(route["globus_root"]) / path.relative_to(root)))
               for route in _globusFilesystems(machine) for name in route["filesystem_roots"]
               if path.is_relative_to(root := pathlib.PurePosixPath(name))]
    if not matches:
        if machine in MACHINE_IMPLEMENTATIONS and (error := getUnmountedFilesystemError(
            machine, path, "globus_filesystems"
        )):
            raise error
        raise ValueError(f"No Globus endpoint is configured for {machine}:{path}")
    longest_root = max(length for length, _, _ in matches)
    locations = {(endpoint, globus_path) for length, endpoint, globus_path in matches if length == longest_root}
    if len(locations) != 1:
        raise ValueError(f"Ambiguous filesystem-to-Globus routes for machine {machine!r} and path {path!s}")
    return locations.pop()


def pathStatGlobus(machine: str, remote_path: str, dereference=True) -> dict:
    """Return shared metadata for a filesystem path through its Globus collection.

    machine selects a configured machine; remote_path is an absolute filesystem
    path. Return type, size (bytes), permissions (octal string), user, group,
    and last_modified (UTC ISO 8601 string). Globus follows valid symlinks;
    dereference=False raises NotImplementedError for those links. Missing paths
    raise FileNotFoundError after checking that the collection itself exists.
    Authentication, permission and connectivity failures propagate unchanged.
    This read needs transfer credentials but no personal endpoint or staging.
    """
    endpoint, path = getRemoteGlobusLocation(machine, remote_path)
    endpoint = replaceSpecialGlobusEndpoint(endpoint)
    try:
        metadata = _globus_operation("operation_stat", endpoint, path=path)
    except globus_sdk.TransferAPIError as error:
        if error.http_status != 404 or error.code not in {"ClientError.NotFound", "NotFound"}:
            raise
        # Collections can report NotFound or ClientError.NotFound for absent
        # paths; a 404 can also mean that the collection itself is unavailable.
        # Confirm collection access before reporting a nonexistent filesystem path.
        _globus_operation("get_endpoint", endpoint)
        raise FileNotFoundError(remote_path) from error
    if not dereference and metadata.get("link_target") is not None:
        raise NotImplementedError("Globus cannot stat a symlink itself; use dereference=True")
    modified = metadata.get("last_modified")
    return {
        "type": metadata["type"],
        "size": metadata["size"],
        "permissions": metadata.get("permissions"),
        "user": metadata.get("user"),
        "group": metadata.get("group"),
        "last_modified": datetime.fromisoformat(modified).astimezone(timezone.utc).isoformat() if modified else None,
    }


def pathTypeGlobus(machine: str, remote_path: str) -> str:
    """Return a basic file-type description compatible with existence checks.

    machine and remote_path identify a configured machine and absolute
    filesystem path. Globus stat distinguishes types, not file contents. Return
    'directory', 'regular file', or the reported special-file type. A missing
    path returns 'cannot open: No such file or directory'; other errors propagate.
    """
    try:
        metadata = pathStatGlobus(machine, remote_path)
    except FileNotFoundError:
        return "cannot open: No such file or directory"
    return {"dir": "directory", "file": "regular file"}.get(metadata["type"], metadata["type"])


def remoteLsGlobus(machine: str, remote_path: str) -> list[str]:
    """List an absolute machine filesystem directory through Globus.

    Return child names, including hidden entries, without recursing. Resolve the
    machine's configured collection mapping; collection/authentication errors
    propagate. No personal endpoint or staging directory is needed.
    """
    endpoint, path = getRemoteGlobusLocation(machine, remote_path)
    response = _globus_operation("operation_ls", replaceSpecialGlobusEndpoint(endpoint), path=path, show_hidden=True)
    return [entry["name"] for entry in response["DATA"]]


def remoteMkdirGlobus(machine: str, remote_path: str, create_parents=True, allow_unsafe=False) -> None:
    """Create an absolute machine filesystem directory through Globus.

    Return None on success. With create_parents=True, inspect ancestors and
    create missing directories from parent to child; existing directories are
    accepted. With False, request only the target directory. Unless allow_unsafe
    is set, both the target and every ancestor to be created must be sandboxed.
    Reads/mkdir use transfer credentials without local staging. Unexpected
    authentication, permission, connectivity and mkdir errors propagate.
    """
    path = _absolute_remote_path(remote_path)
    if not allow_unsafe and not checkSafePath(machine, str(path)):
        raise ValueError(f"Path {path} is outside the sandbox directories")
    pending = [path]
    if create_parents:
        pending = []
        current = path
        while True:
            try:
                metadata = pathStatGlobus(machine, str(current))
            except FileNotFoundError:
                if not allow_unsafe and not checkSafePath(machine, str(current)):
                    raise ValueError(f"Parent {current} is outside the sandbox directories")
                pending.append(current)
                if current == current.parent:
                    raise
                current = current.parent
            else:
                if metadata["type"] != "dir":
                    raise NotADirectoryError(str(current))
                break
    # Validate the full creation plan before modifying any directory.
    locations = [(item, getRemoteGlobusLocation(machine, str(item))) for item in reversed(pending)]
    if not locations:
        return
    for item, (endpoint, globus_path) in locations:
        try:
            _globus_operation("operation_mkdir", replaceSpecialGlobusEndpoint(endpoint), path=globus_path)
        except globus_sdk.TransferAPIError as error:
            if not create_parents or error.code != "ExternalError.MkdirFailed.Exists":
                raise
            # Another process may have created it after the ancestor checks.
            if pathStatGlobus(machine, str(item))["type"] != "dir":
                raise


def _file_transfer_location(machine, remote_path, remote_path_type, remote_endpoint):
    """Resolve a file operation's explicit namespace and collection selection."""
    if remote_path_type == "filesystem":
        if remote_endpoint is not None:
            raise ValueError("remote_endpoint is only needed with remote_path_type='globus'")
        return getRemoteGlobusLocation(machine, remote_path)
    if remote_path_type != "globus":
        raise ValueError("remote_path_type must be 'filesystem' or 'globus'")
    globus_path = _absolute_remote_path(remote_path)
    endpoints = {
        replaceSpecialGlobusEndpoint(route["endpoint"])
        for route in _globusFilesystems(machine.lower())
        if globus_path.is_relative_to(pathlib.PurePosixPath(route["globus_root"]))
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
    """Translate an OS-accessible staging path into the personal Globus namespace."""
    staging_local = Path(getAbsoluteLocalPath(staging["staging_directory_local"]))
    local_path = Path(getAbsoluteLocalPath(local_filesystem_path))
    try:
        relative_path = local_path.relative_to(staging_local)
    except ValueError:
        return None
    return str(_absolute_remote_path(staging["staging_directory_globus"]) / relative_path)


def createGlobusStagingDirectory() -> tuple[Path, str]:
    """Create a unique directory inside the personal endpoint's staging area.

    Uses the configured personal endpoint. Return its local Path and
    corresponding Globus path. The caller owns the
    temporary directory and must remove it after the transfer finishes.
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


def uploadFileGlobus(machine: str, remote_path: str, local_filesystem_path: str, *,
                     remote_path_type: Literal["filesystem", "globus"] = "filesystem",
                     remote_endpoint: str | None = None) -> str:
    """Upload a local file, blocking until the personal-endpoint transfer finishes.

    local_filesystem_path is accessible to the manager's OS. remote_path names
    the destination FILE, in the machine filesystem by default. Set
    remote_path_type='globus' to provide a Globus-visible file path instead;
    remote_endpoint selects its collection UUID/tag when the machine has
    overlapping Globus namespaces. Filesystem mode selects it automatically.
    Uploads must fall within a configured sandbox in the selected namespace.
    Returns the transfer ID. Local staging and filename changes are automatic.
    """
    from ...api_general import getSlurmGlobusFilesystems

    source_filesystem_path = Path(getAbsoluteLocalPath(local_filesystem_path))
    if not source_filesystem_path.is_file():
        raise ValueError(f"Local upload source is not a file: {local_filesystem_path!r}")
    remote_endpoint, remote_globus_path = _file_transfer_location(
        machine, remote_path, remote_path_type, remote_endpoint
    )
    slurm_routes = getSlurmGlobusFilesystems().get(machine.lower(), ())
    if remote_path_type == "filesystem" and not any(
        str(route.endpoint) == replaceSpecialGlobusEndpoint(remote_endpoint) for route in slurm_routes
    ):
        safe = checkSafePath(machine, remote_path)
    else:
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
        return globusCopy(
            remote_endpoint, f"{remote_globus_file.parent}/", "personal", staged_globus_path,
            allow_unsafe=True, block_until_complete=True,
            label="AmSC job manager file upload",
        )
    finally:
        if temporary_directory is not None:
            shutil.rmtree(temporary_directory, ignore_errors=True)


def downloadFileGlobus(machine: str, local_filesystem_path: str, remote_path: str, *,
                       remote_path_type: Literal["filesystem", "globus"] = "filesystem",
                       remote_endpoint: str | None = None, allow_unsafe=False) -> str:
    """Download through the personal endpoint, blocking until the file is local.

    local_filesystem_path is an OS-accessible destination filename or existing
    directory within a configured local sandbox, /tmp, or the personal-endpoint
    staging directory. allow_unsafe=True permits another final local destination;
    the configured staging directory is always authorized for staging writes.
    remote_path names the source FILE, in the machine filesystem by
    default. Set remote_path_type='globus' for a Globus-visible path;
    remote_endpoint selects its collection UUID/tag if the machine has
    overlapping namespaces. Staging and renaming are automatic. Returns the
    local file path.
    """
    from ...api_general import isDirectory

    staging = getPersonalStagingConfiguration()
    output_filesystem_path = Path(getAbsoluteLocalPath(local_filesystem_path))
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
        globusCopy(
            "personal", f"{staging_destination_globus_path}/", remote_endpoint, remote_globus_path,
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
            ``"dtn"``), or an IRI machine name. Matching is case-insensitive.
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
    from ...api_general import getSlurmGlobusFilesystems

    endpoint = endpoint.lower()
    if endpoint in special_globus_endpoints:
        return replaceSpecialGlobusEndpoint(endpoint)
    if endpoint in MACHINE_IMPLEMENTATIONS or endpoint in getSlurmGlobusFilesystems():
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
        path: An absolute path without ``..``. Its namespace is specified by
            ``path_type``.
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
    from ...api_general import getSlurmGlobusFilesystems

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
    machines = MACHINE_IMPLEMENTATIONS.keys() | getSlurmGlobusFilesystems().keys()
    machine_endpoint = endpoint in machines
    collection = None if machine_endpoint else replaceSpecialGlobusEndpoint(endpoint)
    matches = []
    for machine in ([endpoint] if machine_endpoint else machines):
        for route in _globusFilesystems(machine):
            route_collection = replaceSpecialGlobusEndpoint(route["endpoint"])
            if collection is not None and route_collection != collection:
                continue
            for root_name in route["filesystem_roots"]:
                root = pathlib.PurePosixPath(root_name)
                if filesystem_path.is_relative_to(root):
                    globus_path = str(pathlib.PurePosixPath(route["globus_root"]) / filesystem_path.relative_to(root))
                    matches.append((len(root.parts), route_collection, globus_path))
    if not matches:
        if endpoint in MACHINE_IMPLEMENTATIONS and (error := getUnmountedFilesystemError(endpoint, filesystem_path, "globus_filesystems")):
            raise error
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

    Note that, unlike checkSafePath, if an endpoint is not known (i.e. it cannot be mapped to a machine), this check will *allow* the Globus write. We
    only enforce sandboxing on known machines.

    Machine filesystem sandbox roots are translated to Globus paths before
    comparison. Personal endpoint staging roots are validated separately by
    _resolve_transfer_path for both sides of a transfer.

    Args:
        endpoint: Destination collection UUID, configured endpoint tag, or
            machine name. It is resolved to a collection identifier for the
            comparison.
        destination_globus_path: Absolute destination path in that collection's
            Globus namespace, rather than a machine filesystem path.
        machine: Optional machine name that limits the check to that machine's
            sandbox directories. When supplied, a path with no matching
            sandbox is rejected.

    Returns:
        ``True`` if the destination lies within an applicable sandbox, or if
        no configured sandbox applies and no machine was specified. ``False``
        if a machine was specified or a sandbox matches the collection, but
        the path lies outside the allowed roots. Before authorizing a registered
        root, validate outstanding directories on its machine. This can require
        authentication or a missing-directory creation query on first use.
    """
    from ...api_general import getSlurmGlobusFilesystems

    endpoint_uuid = _resolve_globus_endpoint(endpoint, destination_globus_path)
    destination = _absolute_remote_path(destination_globus_path)
    known_endpoint = machine is not None
    if machine is None and endpoint_uuid == special_globus_endpoints.get("personal"):
        staging = getPersonalStagingConfiguration()
        return destination.is_relative_to(_absolute_remote_path(staging["staging_directory_globus"]))

    # Slurm paths are local, so validate the translated destination with the
    # filesystem sandbox check, including its symlink resolution.
    local_machines = set()
    for slurm_machine, routes in getSlurmGlobusFilesystems().items():
        if machine is not None and slurm_machine != machine.lower():
            continue
        collection_routes = [route for route in routes if str(route.endpoint) == endpoint_uuid]
        if not collection_routes:
            continue
        local_machines.add(slurm_machine)
        known_endpoint = True
        if not manager_globals.getSandboxDirs(slurm_machine).get(slurm_machine):
            continue
        local_paths = [
            Path(filesystem_root) / destination.relative_to(root)
            for route in collection_routes
            if destination.is_relative_to(root := pathlib.PurePosixPath(route.globus_root))
            for filesystem_root in route.filesystem_roots
        ]
        # Every local alias for the collection path must stay in the sandbox.
        if local_paths and all(checkSafePath(slurm_machine, path, allow_tmp=False, api_impl="slurm")
                               for path in local_paths):
            return True
    for sandbox_machine, directories in (manager_globals.remote_workdir or {}).items():
        if (sandbox_machine not in MACHINE_IMPLEMENTATIONS or sandbox_machine in local_machines
                or (machine is not None and sandbox_machine != machine.lower())):
            continue
        # An empty registration still identifies a known, restricted collection.
        # Removing its last sandbox must not turn it into an unrestricted UUID.
        if any(replaceSpecialGlobusEndpoint(route['endpoint']) == endpoint_uuid
               for filesystem in getMountedFilesystems(sandbox_machine).values()
               for route in filesystem.get('globus_filesystems', [])):
            known_endpoint = True
        for registration in directories:
            sandbox_filesystem_path = registration.path
            try:
                sandbox_endpoint, sandbox_globus_path = getRemoteGlobusLocation(sandbox_machine, sandbox_filesystem_path)
            except ValueError:
                # An unmapped filesystem cannot authorize a Globus write.
                continue
            if replaceSpecialGlobusEndpoint(sandbox_endpoint) != endpoint_uuid:
                continue
            known_endpoint = True
            if destination.is_relative_to(_absolute_remote_path(sandbox_globus_path)):
                manager_globals.validateSandboxDirs(sandbox_machine)
                # Directory checks can block; honor removal while they waited.
                if any(root.path == sandbox_filesystem_path and root.validated
                       for root in (manager_globals.remote_workdir or {}).get(sandbox_machine, [])):
                    return True
    if known_endpoint:
        return False
    return True


def globusCopy(dest_endpoint: str, dest_path: str,
               source_endpoint: str, source_path: str,
               allow_unsafe=False,
               block_until_complete=False,
               label: str | None = None, *,
               source_path_type: Literal["filesystem", "globus"] = "globus",
               dest_path_type: Literal["filesystem", "globus"] = "globus") -> str:
    """
    Transfer between collections, translating filesystem paths when requested.
    Args:
       dest_endpoint: Destination collection UUID, endpoint tag, or machine name.
       dest_path: Destination directory in the selected path namespace.
       source_endpoint: Source collection UUID, endpoint tag, or machine name.
       source_path: Source file or directory in the selected path namespace.
       allow_unsafe : Allow movement to paths outside of the sandbox or user permissions
       block_until_complete : Poll the transfer status every 20s until the transfer is complete before returning
       source_path_type: Namespace of source_path; defaults to 'globus'.
       dest_path_type: Namespace of dest_path; defaults to 'globus'.
    Return:
       The transfer ID as a string

    Notes:
       Filesystem paths require a configured route for the named machine or
       collection; unknown or ambiguous routes raise ValueError. Personal
       endpoint paths must be within the configured staging root in their
       selected namespace. Local staging and file movement are handled by
       uploadFileGlobus and downloadFileGlobus, not by this function.
       Sandbox filesystem roots are translated before checking the destination.
       If the source is a file, its filename is preserved in the destination
       directory. For a directory source, only its contents are copied.
    """
       
    destination_uuid, dest_globus_path = _resolve_transfer_path(dest_endpoint, dest_path, dest_path_type)
    source_uuid, source_globus_path = _resolve_transfer_path(source_endpoint, source_path, source_path_type)
    dest_globus_path = dest_globus_path.rstrip("/") + "/"
    wfapiLog(f"Initiating globus copy from {source_uuid}:{source_globus_path} to {destination_uuid}:{dest_globus_path}")
    from ...api_general import getSlurmGlobusFilesystems

    machine = dest_endpoint.lower()
    if machine not in MACHINE_IMPLEMENTATIONS and machine not in getSlurmGlobusFilesystems():
        machine = None
    if not allow_unsafe and not checkSafeGlobusPath(destination_uuid, dest_globus_path, machine=machine):
        raise Exception(f"Attempting to copy data to a disallowed Globus location on {dest_endpoint}")

    trans_args = {
        "source_uuid": source_uuid, "source_path": source_globus_path,
        "destination_uuid": destination_uuid, "destination_path": dest_globus_path,
        "label": label or "FemtoMeas transfer",
    }
    response, status = _transfer_post("movement/transfer/globus", data=trans_args)
    if status != 200:
        raise Exception("Globus transfer failed, response content: " + json.dumps(response))
    transfer_id = response["transfer_uuid"]
    if block_until_complete:
        while (status := globusTransferStatus(transfer_id)) == "ACTIVE":
            wfapiLog(".", end="", flush=True)
            time.sleep(20)
        wfapiLog(status)
        if status != "SUCCEEDED":
            raise RuntimeError(f"Globus transfer {transfer_id} finished with status {status}")
    return transfer_id
