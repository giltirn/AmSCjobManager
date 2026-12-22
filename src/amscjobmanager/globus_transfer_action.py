from dataclasses import field
from pydantic import ConfigDict, StrictStr
from pydantic.dataclasses import dataclass
from typing import Literal
from .action_summaries import ActionSummary, registerActionSummarySchema
from .actions_base import ActionClass, replaceWorkflowIdSubstring, TransferActionBase
from .action_info import registerActionSchema
from .api_general import (
    cancelGlobusTransfer, findGlobusTransferByLabel, globusCopy,
    globusTransferStatus,
)
from .globals import spoof_enabled
from .action_manager import ActionStatus
from .async_action_manager import AsyncActionManager
import sqlite3

@registerActionSummarySchema
class GlobusTransferSummary(ActionSummary):
    """Origin/destination endpoint:path strings, with unexpanded placeholders.

    summary_type identifies the curated schema; no operations or contents are exposed.
    """

    summary_type: Literal['globus_transfer'] = 'globus_transfer'
    origin: str
    destination: str


@registerActionSchema
@dataclass(config=ConfigDict(extra="forbid"))
class GlobusTransfer(TransferActionBase):
    """Transfer between collections, using Globus-visible paths by default.

    source_path is a file or directory in the source collection; dest_path is
    a directory in the destination collection. Set either path type to
    "filesystem" to translate a configured machine path to a Globus path.
    Endpoint strings identify configured tags or UUIDs. Both path types default
    to 'globus'; paths support <WORKFLOWID>. type is always 'globus_transfer'.
    """
    #The <WORKFLOWID> substring will be replaced by the workflow ID if present in the path strings
    dest_endpoint: StrictStr
    dest_path: StrictStr
    source_endpoint: StrictStr
    source_path: StrictStr
    source_path_type: Literal["filesystem", "globus"] = "globus"
    dest_path_type: Literal["filesystem", "globus"] = "globus"
    type: Literal["globus_transfer"] = field(default="globus_transfer", kw_only=True)

    def initiateAction(self, workflow_id, name: str | None = None)-> str:
        """Expand workflow paths and submit an asynchronous Globus transfer.

        workflow_id (positive int) is the owning workflow database ID used for
        <WORKFLOWID> expansion. name (str | None) is the optional transfer label.
        Return str, the provider transfer ID; completion is monitored separately.
        """
        source_path = replaceWorkflowIdSubstring(self.source_path, workflow_id)
        dest_path = replaceWorkflowIdSubstring(self.dest_path, workflow_id)
        if not dest_path.endswith("/"):
            dest_path += "/"
        
        return globusCopy(self.dest_endpoint, dest_path, self.source_endpoint, source_path,
                          allow_unsafe=False, block_until_complete=False, label=name,
                          source_path_type=self.source_path_type, dest_path_type=self.dest_path_type)

    def getActionSummary(self) -> GlobusTransferSummary:
        """Return curated origin/destination endpoint:path summaries.

        Take no arguments; return GlobusTransferSummary with origin/destination (str), retaining
        unexpanded workflow placeholders. No API calls occur.
        """
        return GlobusTransferSummary(origin=f'{self.source_endpoint}:{self.source_path}',
                                     destination=f'{self.dest_endpoint}:{self.dest_path}')

class GlobusDataTransfers(AsyncActionManager):
    """Action manager for Globus transfers"""
    terminal_api_statuses = {"SUCCEEDED", "FAILED"}
    def __init__(self, connection : sqlite3.Connection, **kwargs):
        #"ACTIVE"  The task is in progress.
        #"INACTIVE" The task has been suspended and will not continue without intervention. Currently, only credential expiration will cause this state.
        #"SUCCEEDED"  The task completed successfully.
        #"FAILED"  The task or one of its subtasks failed, expired, or was canceled.
        smap = { "ACTIVE" : ActionStatus.ACTIVE, "INACTIVE" : ActionStatus.PROVIDER_HELD, "SUCCEEDED" : ActionStatus.COMPLETED, "FAILED" : ActionStatus.FAILED }
        kwargs.setdefault("action_class", ActionClass.TRANSFER)
        super().__init__(connection, "transfers", smap, **kwargs)
    def _resourceSlots(self, action: TransferActionBase, workflow_id: int) -> tuple[tuple[str, str, int], ...]:
        """Return one pool per collection used by the stored action.

        workflow_id (positive int) expands path placeholders. Custom transfers
        can define their own pools by overriding this method. No provider calls occur.
        """
        if not isinstance(action, GlobusTransfer):
            return ()
        endpoints = set()
        for endpoint, path, path_type in ((action.source_endpoint, action.source_path, action.source_path_type),
                                          (action.dest_endpoint, action.dest_path, action.dest_path_type)):
            if not spoof_enabled:
                from .api_implementations.iri.globus import _resolve_transfer_path
                path = replaceWorkflowIdSubstring(path, workflow_id)
                endpoint, _ = _resolve_transfer_path(endpoint, path, path_type)
            endpoints.add(endpoint.lower())
        limits = self.resource_limits
        return tuple(('transfers', endpoint, limits.transfers.get(endpoint, limits.default_transfers))
                     for endpoint in sorted(endpoints))

    def _queryStatusInternal(self, machine, api_key, api_impl=None):
        """Return observed state for transfer api_key (str) through the transfer service."""
        return {'state': globusTransferStatus(api_key)}

    def _findRemoteActionByName(self, machine, name, api_impl=None, *, submitted_at: int | None = None):
        """Find a transfer ID by exact label name (str), or return None.

        machine, api_impl and submitted_at (Unix seconds or None) are accepted
        for the shared lookup interface. The Globus lookup uses only the label.
        """
        return findGlobusTransferByLabel(name)

    def _cancelActionInternal(self, machine, api_key, api_impl=None):
        """Request cancellation by transfer api_key (str) and return None."""
        cancelGlobusTransfer(api_key)
