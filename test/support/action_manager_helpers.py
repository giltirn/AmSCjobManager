"""Deterministic adapters for existing reconciliation/crash-boundary tests.

These adapters call the production sequential reconciliation bodies directly.
They isolate database/retry logic from thread scheduling; test_action_workers
exercises the real asynchronous supervisors and process-restart recovery.
"""

import time

from amscjobmanager.action_manager import ActionStatus, ActionStatusGroup, SimulatedCrash
from amscjobmanager.logging import wfmanLog
from amscjobmanager.api_action_manager import APIActions
from amscjobmanager.compute_action_manager import ComputeActions
from amscjobmanager.globus_transfer_action import GlobusDataTransfers


class DirectAsyncActions:
    """Execute asynchronous-manager reconciliation on the test caller thread."""

    def requestCancellation(self, action_id, *, conn=None):
        """Return cancellation status for global action_id, using optional SQLite transaction conn."""
        status = super().requestCancellation(action_id, conn=conn)
        if conn is None and status == ActionStatus.CANCELING:
            self._reconcileCancelingAction(action_id)
            status, _ = self.queryRecordedStatus(action_id)
        return status

    def progress(self):
        """Run one deterministic reconciliation pass and return None."""
        for action_id, status in self._unfinishedActions():
            try:
                if status == ActionStatus.WAITING:
                    if self._admitAction(action_id):
                        self._reconcileScheduledAction(action_id)
                elif status == ActionStatus.CANCELING:
                    self._reconcileCancelingAction(action_id)
                elif status in ActionStatusGroup.LIVE.value:
                    self.queryRecordedStatus(action_id)
                else:
                    self._reconcileScheduledAction(action_id)
            except SimulatedCrash:
                raise
            except Exception as exc:
                wfmanLog(f'Deterministic worker action {action_id} deferred: {exc}')

    def queryRecordedStatus(self, action_id, *, force_update=False):
        """Read/poll action_id using the old test timing contract.

        force_update (bool, default False) forces a synchronous poll; otherwise
        use this manager's configured poll_freq delay in seconds. Return
        (ActionStatus, provider status).
        Production supervisor tests do not use this adapter.
        """
        status, api_status = super().queryRecordedStatus(action_id)
        with self.conn as conn:
            row = conn.execute(f'SELECT last_update FROM {self._execution_view} WHERE action_id = ?', (action_id,)).fetchone()
        if status in ActionStatusGroup.LIVE.value and (force_update or int(time.time()) > row['last_update'] + self.poll_freq):
            self._pollAction(action_id)
            status, api_status = super().queryRecordedStatus(action_id)
        return status, api_status


class DirectComputeActions(DirectAsyncActions, ComputeActions):
    """Production compute reconciliation with deterministic test dispatch."""


class DirectGlobusActions(DirectAsyncActions, GlobusDataTransfers):
    """Production transfer reconciliation with deterministic test dispatch."""


class DirectAPIActions(APIActions):
    """Production API sequence execution without background scheduling in deterministic tests."""

    def progress(self):
        """Resume checkpointed API records synchronously and return None."""
        for action_id, status in self._unfinishedActions():
            if status == ActionStatus.CANCELING:
                self._completeCancellation(action_id)
            elif status != ActionStatus.WAITING or self._admitAction(action_id):
                self._executeAction(action_id)


def advanceWorkers(workflows) -> None:
    """Advance deterministic manager fixtures before observing WorkflowData state.

    workflows (WorkflowData) owns the test managers. Return None after one
    scheduling/cancellation pass for each DirectAsyncActions record. Real worker
    managers are untouched. This explicitly substitutes for background execution;
    WorkflowData itself only polls the resulting records. Propagate simulated
    crashes, while ordinary API errors retain durable intent for the next pass.
    """
    for manager in workflows.action_man.values():
        if isinstance(manager, DirectAsyncActions):
            manager.progress()

def startWorkflows(workflows, workflow_ids):
    """Dispatch selected workflow_ids (list[int]) in synchronous test managers.

    workflows is WorkflowData. Return None after releasing its selected stages,
    then advancing only the selected synchronous records. Surface crash hooks
    at the same committed boundaries as real workers.
    """
    workflows.startWorkflows(workflow_ids)
    for workflow_id in workflow_ids:
        state = workflows.workflowState(workflow_id)
        if state['head_action_status'] != ActionStatus.WAITING:
            continue
        manager = workflows.getManager(state['head_action_class'])
        if isinstance(manager, (DirectAsyncActions, DirectAPIActions)):
            action_id = state['head_action_id']
            if manager._admitAction(action_id):
                if isinstance(manager, DirectAsyncActions):
                    manager._reconcileScheduledAction(action_id)
                else:
                    manager._executeAction(action_id)
    workflows._maybeSimulateCrash('action_state_persisted_before_workflow_head_update')
    workflows._syncWorkflowStatuses()


def admitAction(manager, action_id):
    """Release and admit positive action_id in manager (ActionManager) without launching it."""
    with manager.conn as conn:
        manager.scheduleAction(conn, action_id)
    manager._admitAction(action_id)
