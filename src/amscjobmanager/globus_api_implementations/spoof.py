"""Simulate Globus transfers and report them in the shared SPOOF history."""

import random
import time as timemodule
from typing import Literal

from ..api_implementations import spoof as history
from ..logging import wfapiLog

tid = 0
transfers = {}
transfer_labels = {}
transfer_details = {}
_canceled_transfers = set()


_completion_delay = None


def resetTransfers(completion_delay: float | None) -> None:
    """Clear simulated transfers and set the delay in seconds, or None for random delays."""
    global tid, _completion_delay
    tid = 0
    _completion_delay = completion_delay
    transfers.clear()
    transfer_labels.clear()
    transfer_details.clear()
    _canceled_transfers.clear()


def globusCopy(dest_endpoint: str, dest_path: str,
               source_endpoint: str, source_path: str,
               allow_unsafe=False,
               block_until_complete=False,
               label: str | None = None, *,
               source_path_type: Literal["filesystem", "globus"] = "globus",
               dest_path_type: Literal["filesystem", "globus"] = "globus",
               submission_id: str | None = None) -> str:
    """Record a simulated transfer and return its generated task ID.

    The source and destination endpoints are collection tags or IDs. Their
    paths use the namespaces selected by source_path_type and dest_path_type.
    label optionally names the task. The live-only options allow_unsafe,
    block_until_complete and submission_id are accepted for compatibility.
    """
    if "~" in source_path or "~" in dest_path:
        raise ValueError("Paths containing '~' are not supported; use an explicit path")
    from ..globus import special_globus_endpoints
    personal_uuid = special_globus_endpoints.get("personal", "").lower()
    personal_endpoints = {"personal", personal_uuid} if personal_uuid else {"personal"}
    if (source_path_type != "globus" or dest_path_type != "globus"
            or source_endpoint.lower() in personal_endpoints or dest_endpoint.lower() in personal_endpoints):
        from ..globus import _resolve_transfer_path
        dest_endpoint, dest_path = _resolve_transfer_path(dest_endpoint, dest_path, dest_path_type)
        source_endpoint, source_path = _resolve_transfer_path(source_endpoint, source_path, source_path_type)
    wfapiLog(f"Initiating globus copy from {source_endpoint}:{source_path} to {dest_endpoint}:{dest_path}")
    # Record a fake provider submission and its expected completion time.
    active_time = random.randint(1, 3) if _completion_delay is None else _completion_delay
    global tid
    key = f"transfer_{tid}"
    tid += 1
    transfers[key] = timemodule.time() + active_time
    transfer_labels[key] = label
    transfer_details[key] = {
        "source_endpoint": source_endpoint,
        "source_path": source_path,
        "dest_endpoint": dest_endpoint,
        "dest_path": dest_path,
    }
    history.recordSpoofActionEvent("submitted", "transfer", key, label, transfer_details[key])
    wfapiLog("Fake transfer", key, "time", active_time)
    return key


def uploadFileGlobus(machine: str, remote_path: str, local_filesystem_path: str, *,
                     remote_path_type: Literal["filesystem", "globus"] = "filesystem",
                     remote_endpoint: str | None = None) -> str:
    """Match IRI's selectable remote namespace; file staging is not spoofed."""
    raise NotImplementedError("Globus file staging is unavailable with the SPOOF API")

def downloadFileGlobus(machine: str, local_filesystem_path: str, remote_path: str, *,
                       remote_path_type: Literal["filesystem", "globus"] = "filesystem",
                       remote_endpoint: str | None = None, allow_unsafe=False) -> str:
    """Match IRI's selectable remote namespace; file staging is not spoofed."""
    raise NotImplementedError("Globus file staging is unavailable with the SPOOF API")
   
def globusTransferStatus(transfer_id: str) -> str:
    """Return the simulated task status and record its first observed completion."""
    if transfer_id in _canceled_transfers:
        return "FAILED"
    if timemodule.time() >= transfers[transfer_id]:
        status = "SUCCEEDED"
    else:
        status = "ACTIVE"
    if status == "SUCCEEDED" and not any(
        event["event"] == "completed" and event["api_key"] == transfer_id
        for event in history.getSpoofActionHistory()
    ):
        history.recordSpoofActionEvent(
            "completed", "transfer", transfer_id, transfer_labels[transfer_id],
            transfer_details[transfer_id],
        )
    return status

def cancelGlobusTransfer(transfer_id: str) -> None:
    """Mark a simulated Globus transfer canceled."""
    if transfer_id not in transfers:
        raise ValueError(f"Unknown transfer_id: {transfer_id}")
    _canceled_transfers.add(transfer_id)
    history.recordSpoofActionEvent(
        "canceled", "transfer", transfer_id, transfer_labels[transfer_id],
        transfer_details[transfer_id],
    )

def findGlobusTransferByLabel(label: str) -> str | None:
    """Return the unique simulated task ID carrying label, or None if absent."""
    matches = [transfer_id for transfer_id, task_label in transfer_labels.items() if task_label == label]
    if len(matches) > 1:
        raise RuntimeError(f"Multiple fake Globus transfers use submission label {label!r}")
    return None if not matches else matches[0]
