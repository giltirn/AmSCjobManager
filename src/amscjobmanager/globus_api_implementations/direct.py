"""Globus Transfer REST requests and their OAuth credentials."""

import json
import threading
import time
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath

import globus_sdk
from globus_sdk.scopes import TransferScopes

from ..auth_workers import authentication_workers
from ..globals import checkSafePath
from ..globus import (
    _absolute_remote_path, _findTransferByLabel, getRemoteGlobusLocation,
    loadGlobusTokens, replaceSpecialGlobusEndpoint, saveGlobusTokens,
)
from ..logging import wfapiLog, wfapiUserQuery
from ..workers import WorkerInterrupted, checkForThreadCurrentWorkerInterruption

# OAuth credentials are loaded on demand and shared by subsequent requests.
DEFAULT_CLIENT_ID = "eb18f0bb-4c76-43b5-88f1-750782be30ad"
_RESOURCE = "transfer.api.globus.org"
_lock = threading.RLock()
_token_path = Path.home() / ".globus" / "amsc-globus-transfer.json"
_client_id = DEFAULT_CLIENT_ID
_token: dict | None = None


def initialize(token_path: str | None, client_id: str | None) -> None:
    """Set an optional token filename and OAuth native-app ID, clearing cached credentials."""
    global _token_path, _client_id, _token
    with _lock:
        _token_path = Path(token_path) if token_path is not None else Path.home() / ".globus" / "amsc-globus-transfer.json"
        _client_id = client_id or DEFAULT_CLIENT_ID
        _token = None


def getToken(authorization_parameters: dict | None = None) -> str:
    """Return an access token for Globus Transfer or handle a collection auth challenge.

    authorization_parameters (dict | None) comes from Globus. Renew credentials
    in the shared authentication worker and persist them before publishing.
    """
    global _token
    with _lock:
        if (authorization_parameters is None and _token
                and _token.get("expires_at_seconds", 0) > time.time() + 60):
            return _token["access_token"]

        path, client_id = _token_path, _client_id

        def authenticate() -> dict:
            """Load, refresh or authorize the captured Globus credential and return its token dictionary."""
            client = globus_sdk.NativeAppAuthClient(client_id)
            stored = loadGlobusTokens(path) or {}
            if {"AMSC_PAT", "token", "globus_transfer"} & stored.keys():
                raise ValueError("Use a separate token cache for implementations.globus.token_path")
            if (authorization_parameters is None and stored.get("access_token")
                    and stored.get("expires_at_seconds", 0) > time.time() + 60):
                return stored
            if authorization_parameters is None and stored.get("refresh_token"):
                try:
                    response = client.oauth2_refresh_token(stored["refresh_token"])
                    token = response.by_resource_server[_RESOURCE]
                    token.setdefault("refresh_token", stored["refresh_token"])
                    checkForThreadCurrentWorkerInterruption()
                    saveGlobusTokens(path, token)
                    return token
                except globus_sdk.AuthAPIError as exc:
                    wfapiLog(f"Globus token refresh failed ({exc.http_status}). Requesting authorization.")

            parameters = authorization_parameters or {}
            client.oauth2_start_flow(
                requested_scopes=[TransferScopes.all, *parameters.get("required_scopes", [])],
                refresh_tokens=True,
            )
            options = {name: parameters[name] for name in (
                "session_required_identities", "session_required_single_domain", "session_required_policies",
                "session_required_mfa", "session_message",
            ) if parameters.get(name) is not None and parameters[name] != []}
            url = client.oauth2_get_authorize_url(prompt="login", **options)
            while True:
                try:
                    code = wfapiUserQuery("Globus Transfer login", f"Open {url}\nEnter authorization code:")
                except EOFError as exc:
                    raise RuntimeError("Globus Transfer authorization requires a user response") from exc
                try:
                    response = client.oauth2_exchange_code_for_tokens(code)
                except WorkerInterrupted:
                    raise
                except globus_sdk.AuthAPIError as exc:
                    wfapiLog(f"Globus authorization code was rejected ({exc.http_status}).")
                else:
                    break
            token = response.by_resource_server[_RESOURCE]
            checkForThreadCurrentWorkerInterruption()
            saveGlobusTokens(path, token)
            return token

        context = ("direct-globus", str(path), client_id, json.dumps(authorization_parameters, sort_keys=True))
        _, _token = authentication_workers.run(context, authenticate)
        return _token["access_token"]


# Provider requests use the current OAuth token.
def operation(method: str, *args, **kwargs):
    """Call the named TransferClient method and return its response.

    args and kwargs are forwarded unchanged. Retry once for a collection's
    authorization challenge. Submission callers reuse the same submission ID.
    """
    token = getToken()
    for attempt in range(2):
        client = globus_sdk.TransferClient(authorizer=globus_sdk.AccessTokenAuthorizer(token))
        try:
            return getattr(client, method)(*args, **kwargs)
        except globus_sdk.TransferAPIError as error:
            body = error.raw_json
            parameters = body.get("authorization_parameters") if isinstance(body, dict) else None
            if attempt or error.http_status not in {401, 403} or not isinstance(parameters, dict):
                raise
            wfapiLog("Globus requires reauthorization for", method)
            token = getToken(parameters)


def getTransferSubmissionId() -> str:
    """Allocate a Globus submission ID for a new transfer request."""
    return operation("get_submission_id")["value"]


def submitTransfer(source_uuid: str, source_path: str, destination_uuid: str, destination_path: str,
                   label: str, submission_id: str | None = None, *, source_is_file: bool = False) -> str:
    """Submit resolved collection UUIDs and Globus paths and return the task ID.

    destination_path names a directory. label identifies the task in lookup.
    submission_id reuses an allocated ID when retrying the same request.
    source_is_file=True means the caller already verified the source is a file.
    """
    # A staged upload already knows the item type. Let Globus check source
    # availability during the transfer instead of requiring a separate stat.
    recursive = False
    if not source_is_file:
        metadata = operation("operation_stat", source_uuid, path=source_path)
        recursive = metadata["type"] in {"dir", "directory"}
    destination = destination_path if recursive else destination_path + PurePosixPath(source_path).name
    data = globus_sdk.TransferData(
        source_uuid, destination_uuid, label=label,
        submission_id=submission_id or getTransferSubmissionId(),
        notify_on_succeeded=False, notify_on_failed=False, notify_on_inactive=False,
    )
    data.add_item(source_path, destination, recursive=recursive)
    return operation("submit_transfer", data)["task_id"]


def globusTransferStatus(transfer_id: str) -> str:
    """Return the Globus status string for transfer_id and log unsuccessful states."""
    response = operation("get_task", transfer_id)
    if response["status"] in {"FAILED", "INACTIVE"}:
        wfapiLog(f"Globus transfer {transfer_id} reported {response['status']}: {dict(response.data) if hasattr(response, 'data') else response}")
    return response["status"]


def cancelGlobusTransfer(transfer_id: str) -> None:
    """Request cancellation of the Globus task identified by transfer_id."""
    operation("cancel_task", transfer_id)


def findGlobusTransferByLabel(label: str) -> str | None:
    """Return the task ID for an exact Globus label (str), or None if absent."""
    return _findTransferByLabel(operation, label)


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
        metadata = operation("operation_stat", endpoint, path=path)
    except globus_sdk.TransferAPIError as error:
        if error.http_status != 404 or error.code not in {"ClientError.NotFound", "NotFound"}:
            raise
        # Collections can report NotFound or ClientError.NotFound for absent
        # paths; a 404 can also mean that the collection itself is unavailable.
        # Confirm collection access before reporting a nonexistent filesystem path.
        operation("get_endpoint", endpoint)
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
    response = operation("operation_ls", replaceSpecialGlobusEndpoint(endpoint), path=path, show_hidden=True)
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
            operation("operation_mkdir", replaceSpecialGlobusEndpoint(endpoint), path=globus_path)
        except globus_sdk.TransferAPIError as error:
            if not create_parents or error.code != "ExternalError.MkdirFailed.Exists":
                raise
            # Another process may have created it after the ancestor checks.
            if pathStatGlobus(machine, str(item))["type"] != "dir":
                raise
