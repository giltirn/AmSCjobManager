"""Globus operations through the IRI movement service and its linked credential."""

import globus_sdk

from ..api_implementations.iri.config import TRANSFER_API_BASE
from ..api_implementations.iri.state import getTransferToken, iri_transfer_client
from .. import globus
from ..globus import _findTransferByLabel
from ..logging import wfapiLog

_token_path: str | None = None


def initialize(token_path: str | None) -> None:
    """Set the optional legacy transfer OAuth token filename without authenticating."""
    global _token_path
    _token_path = token_path


def isConfigured() -> bool:
    """Return whether the manager enabled IRI transfers with a credential file."""
    return _token_path is not None


def operation(method: str, *args, **kwargs):
    """Call a TransferClient method and return its response using the linked credential.

    method names the SDK operation. Forward args and kwargs to that operation.
    """
    # The legacy gateway does not expose all task operations. Its OAuth flow
    # grants a direct Globus credential for the same login to handle them.
    token = getTransferToken("globus_transfer")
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
            token = getTransferToken("globus_transfer", authorization_parameters=parameters)


def submitTransfer(source_uuid: str, source_path: str, destination_uuid: str,
                   destination_path: str, label: str, submission_id: str | None = None, *,
                   source_is_file: bool = False) -> str:
    """Submit resolved collection UUIDs and Globus paths and return the task ID.

    label identifies the transfer for recovery. The legacy IRI request uses
    the label. submission_id and source_is_file are accepted for compatibility
    with the shared backend interface.
    """
    response = iri_transfer_client.post(
        f"{TRANSFER_API_BASE}/movement/transfer/globus",
        headers={"accept": "application/json", "Authorization": f"Bearer {getTransferToken('iriapi_transfer_base')}"},
        json={"source_uuid": source_uuid, "source_path": source_path, "destination_uuid": destination_uuid,
              "destination_path": destination_path, "label": label},
        timeout=300,
    )
    response.raise_for_status()
    return response.json()["transfer_uuid"]


def globusTransferStatus(transfer_id: str) -> str:
    """Return the provider status string for the legacy IRI transfer_id."""
    response = iri_transfer_client.get(
        f"{TRANSFER_API_BASE}/movement/transfer/globus/{transfer_id}",
        headers={"accept": "application/json", "Authorization": f"Bearer {getTransferToken('iriapi_transfer_base')}"},
        timeout=300,
    )
    if response.status_code in {405, 501}:
        return operation("get_task", transfer_id)["status"]
    response.raise_for_status()
    return response.json()["status"]


def cancelGlobusTransfer(transfer_id: str) -> None:
    """Request cancellation of transfer_id using the linked Globus credential."""
    operation("cancel_task", transfer_id)


def findGlobusTransferByLabel(label: str) -> str | None:
    """Return the task ID for an exact label (str), or None if absent."""
    return _findTransferByLabel(operation, label)


def pathStatGlobus(machine: str, remote_path: str, dereference=True) -> dict:
    """Delegate metadata for the machine path and dereference option to direct Globus."""
    return globus.pathStatGlobus(machine, remote_path, dereference=dereference, api_impl="globus")


def pathTypeGlobus(machine: str, remote_path: str) -> str:
    """Return the direct Globus type description for the machine path."""
    return globus.pathTypeGlobus(machine, remote_path, api_impl="globus")


def remoteLsGlobus(machine: str, remote_path: str) -> list[str]:
    """Return child names for the machine directory through direct Globus."""
    return globus.remoteLsGlobus(machine, remote_path, api_impl="globus")


def remoteMkdirGlobus(machine: str, remote_path: str, create_parents=True, allow_unsafe=False) -> None:
    """Create the machine directory through direct Globus with the same options."""
    globus.remoteMkdirGlobus(machine, remote_path, create_parents=create_parents,
                            allow_unsafe=allow_unsafe, api_impl="globus")
