"""Workflow repair, dependency restoration and execution recovery without live services."""

from functools import partial
import multiprocessing
import os
from pathlib import Path
import tempfile
import threading
import time
import unittest
from unittest.mock import Mock, patch

from pydantic import ValidationError

from amscjobmanager import logging as manager_logging
from amscjobmanager.action_manager import ActionStatus, SimulatedCrash
from amscjobmanager.actions_base import ActionClass
from amscjobmanager.api_action_manager import APIActions
from amscjobmanager.api_actions import APIAction, WriteFile
from amscjobmanager.manager_functions import FunctionError
from amscjobmanager.server.functions import FunctionRegistry
from amscjobmanager.workflow import CancellationReason
from amscjobmanager.workflow_data import WorkflowData
from support.action_manager_helpers import advanceWorkers
from support.action_manager_helpers import DirectAPIActions, DirectComputeActions
from support.transfer_harness import TransferHarness, HarnessGlobusTransfer, HarnessGlobusDataTransfers


def restart_and_exit(database: str, workflow_id: int, action_id: int, output: str, boundary: str) -> None:
    """Restart with a replacement API stage and terminate the process at boundary.

    database/output are filesystem paths; workflow_id/action_id are positive
    database IDs; boundary selects a production crash hook. Exit 41 at the
    selected hook, or 42 if it was not reached. No normal cleanup runs.
    """
    workflows = WorkflowData(database, max_workflows_active=0)

    def crash(point):
        """Exit at point (str) when it matches the captured restart boundary."""
        if point == boundary:
            os._exit(41)

    workflows._maybeSimulateCrash = crash
    workflows.restartWorkflow(workflow_id, {action_id: APIAction([WriteFile('local', output, 'repaired')])})
    os._exit(42)


class WorkflowRestartTests(unittest.TestCase):
    """Exercise real database transitions and API writes with a deterministic transfer provider."""

    def setUp(self):
        """Create isolated persistent storage and manager-owned synchronous test dispatch."""
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.path = self.root / 'restart.sqlite'
        self.harness = TransferHarness()
        self.enterContext(patch.object(HarnessGlobusTransfer, 'harness', self.harness))
        self.enterContext(patch.object(manager_logging, 'wfman_log_func', Mock()))
        self.enterContext(patch.object(manager_logging, 'api_log_func', Mock()))
        self.workflows = self.openDatabase()

    def openDatabase(self):
        """Open self.path with synchronous fixture managers; return WorkflowData with cleanup.

        The same provider harness survives reopening, so remote effects can be
        compared with durable state across simulated process crashes.
        """
        workflows = WorkflowData(self.path, max_workflows_active=0, poll_freq=float('inf'),
            _test_action_manager_factories={ActionClass.API: DirectAPIActions,
                ActionClass.COMPUTE: DirectComputeActions, ActionClass.TRANSFER: partial(HarnessGlobusDataTransfers, harness=self.harness)})
        self.addCleanup(workflows.conn.close)
        self.addCleanup(workflows.stopWorkers)
        return workflows

    def test_retry_original_and_replace_pending_stage_preserves_completed_prefix(self):
        """Retry a transient API failure, edit a future action and retain all IDs/history.

        Complete setup, force the next stage to fail without changing its
        definition, then restart with only a pending-stage replacement. A manually
        changed setup artifact must survive, proving completed work is not replayed.
        """
        prefix, output, future = (self.root / name for name in ('prefix', 'output', 'future'))
        workflow_id = self.workflows.enqueueWorkflow([
            APIAction([WriteFile('local', str(prefix), 'original')]),
            APIAction([WriteFile('local', str(output), 'retried')]),
            APIAction([WriteFile('local', str(future), 'old')])], 'campaign', submission_key='submission')
        advanceWorkers(self.workflows)
        self.workflows.startWorkflows([workflow_id])
        with patch.object(WriteFile, 'execute', side_effect=RuntimeError('temporary quota failure')):
            advanceWorkers(self.workflows)
            self.workflows.progressActiveState()
        self.assertEqual(self.workflows.workflowStatus(workflow_id), ActionStatus.FAILED)
        prefix.write_text('preserve successful work')
        ids = [row['action_id'] for row in self.workflows.listWorkflowActions(workflow_id)]
        self.workflows.restartWorkflow(workflow_id, {ids[2]: APIAction([WriteFile('local', str(future), 'new')])})
        self.assertEqual([row['action_status'] for row in self.workflows.listWorkflowActions(workflow_id)],
                         [ActionStatus.COMPLETED, ActionStatus.PENDING, ActionStatus.PENDING])
        self.assertEqual(self.workflows.workflowState(workflow_id)['workflow_stage'], 1)
        for _ in range(4):
            advanceWorkers(self.workflows)
            self.workflows.startWorkflows([workflow_id])
            advanceWorkers(self.workflows)
            self.workflows.progressActiveState()
        self.assertEqual(self.workflows.workflowStatus(workflow_id), ActionStatus.COMPLETED)
        self.assertEqual((prefix.read_text(), output.read_text(), future.read_text()),
                         ('preserve successful work', 'retried', 'new'))
        self.assertEqual([row['action_id'] for row in self.workflows.listWorkflowActions(workflow_id)], ids)
        self.assertEqual(self.workflows.enqueueWorkflow(APIAction(), submission_key='submission'), workflow_id)
        self.assertEqual(self.workflows.workflowState(workflow_id)['workflow_group'], 'campaign')

    def test_replacement_can_change_manager_category(self):
        """Replace a failed transfer with an API stage while retaining its producer key and ID."""
        workflow_id = self.workflows.enqueueWorkflow(HarnessGlobusTransfer(producer_key='done'))
        advanceWorkers(self.workflows)
        self.workflows.startWorkflows([workflow_id])
        self.harness.status_by_api_key['transfer-1'] = 'FAILED'
        advanceWorkers(self.workflows)
        self.workflows.progressActiveState(force_poll=True)
        self.workflows.restartWorkflow(workflow_id, {1: APIAction(producer_key='done')})
        self.assertFalse(self.workflows.getManager(ActionClass.TRANSFER).hasAction(1))
        self.assertEqual(self.workflows.getActionDetails(1).action_class, 'API')
        advanceWorkers(self.workflows)
        self.workflows.startWorkflows([workflow_id])
        advanceWorkers(self.workflows)
        self.workflows.progressActiveState()
        self.assertEqual(self.workflows.workflowStatus(workflow_id), ActionStatus.COMPLETED)
        self.assertEqual(self.harness.submission_count, 1)

    def test_rejections_preserve_definitions_execution_and_workflow_state(self):
        """Reject invalid IDs, completed replacements, graph changes and nonterminal restarts atomically."""
        workflow_id = self.workflows.enqueueWorkflow([
            APIAction(producer_key='prepared'), APIAction(depends_on='prepared', producer_key='tail')])
        advanceWorkers(self.workflows)
        self.workflows.startWorkflows([workflow_id])
        with patch.object(DirectAPIActions, '_executeAction', side_effect=RuntimeError('submission interrupted')):
            with self.assertRaises(RuntimeError):
                advanceWorkers(self.workflows)
                self.workflows.progressActiveState()
        # Resolve the interrupted fixture through normal workflow cancellation.
        self.workflows.cancelWorkflow(workflow_id)
        before = self.workflows.workflowState(workflow_id)
        with self.workflows.conn as conn:
            records = [tuple(row) for row in conn.execute('SELECT * FROM actions ORDER BY action_id')]
        for replacements in ({1: APIAction()}, {99: APIAction()}, {'2': APIAction()},
                             {2: APIAction(depends_on='prepared', producer_key='changed')},
                             {2: APIAction(depends_on=None, producer_key='tail')}):
            with self.subTest(replacements=replacements), self.assertRaises((ValueError, TypeError)):
                self.workflows.restartWorkflow(workflow_id, replacements)
            self.assertEqual(self.workflows.workflowState(workflow_id), before)
            with self.workflows.conn as conn:
                self.assertEqual([tuple(row) for row in conn.execute('SELECT * FROM actions ORDER BY action_id')], records)
        pending = self.workflows.enqueueWorkflow(HarnessGlobusTransfer())
        with self.assertRaises(ValueError):
            self.workflows.restartWorkflow(pending)
        advanceWorkers(self.workflows)
        self.workflows.startWorkflows([pending])
        with self.assertRaises(ValueError):
            self.workflows.restartWorkflow(pending)
        for invalid in (0, -1, True, 999):
            with self.assertRaises(ValueError):
                self.workflows.restartWorkflow(invalid)

    def test_dependency_restoration_is_transitive_and_preserves_user_cancellations(self):
        """Revive viable split/join/OR consumers while keeping User and impossible branches canceled."""
        root = self.workflows.enqueueWorkflow(APIAction(producer_key='root'))
        other = self.workflows.enqueueWorkflow(APIAction(producer_key='other'))
        child = self.workflows.enqueueWorkflow(APIAction(depends_on='root', producer_key='child'))
        leaf = self.workflows.enqueueWorkflow(APIAction(depends_on='child'))
        manual = self.workflows.enqueueWorkflow(APIAction(depends_on='root'))
        both = self.workflows.enqueueWorkflow(APIAction(depends_on=['child', 'AND', 'other']))
        either = self.workflows.enqueueWorkflow(APIAction(depends_on=['root', 'OR', 'other']))
        self.workflows.cancelWorkflow(manual)
        self.workflows.cancelWorkflow(other)
        self.workflows.cancelWorkflow(root)
        self.workflows.restartWorkflow(root)
        for workflow in (root, child, leaf, either):
            self.assertEqual(self.workflows.workflowStatus(workflow), ActionStatus.PENDING)
            self.assertIsNone(self.workflows.workflowState(workflow)['cancellation_reason'])
        self.assertEqual(self.workflows.workflowState(manual)['cancellation_reason'], CancellationReason.User)
        self.assertEqual(self.workflows.workflowState(both)['cancellation_reason'], CancellationReason.UnsatisfiableDependency)
        self.assertEqual(self.workflows.workflowStatus(other), ActionStatus.CANCELED)
        # Restored consumers must still wait for successful producer completion.
        advanceWorkers(self.workflows)
        self.workflows.startWorkflows([child, leaf, either])
        self.assertFalse(self.workflows.getManager(ActionClass.API).hasAction(3))
        self.workflows.restartWorkflow(other)
        self.assertEqual(self.workflows.workflowStatus(both), ActionStatus.PENDING)
        for _ in range(5):
            advanceWorkers(self.workflows)
            self.workflows.startWorkflows([root, other, child, leaf, both, either])
            advanceWorkers(self.workflows)
            self.workflows.progressActiveState()
        self.assertTrue(all(self.workflows.workflowStatus(wid) == ActionStatus.COMPLETED
                            for wid in (root, other, child, leaf, both, either)))
        self.assertEqual(self.workflows.workflowStatus(manual), ActionStatus.CANCELED)

    def test_canceled_prerequisites_and_circular_fallbacks_do_not_revive(self):
        """Do not let an impossible workflow's early output falsely restore other consumers."""
        root = self.workflows.enqueueWorkflow(APIAction(producer_key='root'))
        blocked = self.workflows.enqueueWorkflow([APIAction(producer_key='early'), APIAction(depends_on='root')])
        consumer = self.workflows.enqueueWorkflow(APIAction(depends_on='early'))
        circular = self.workflows.enqueueWorkflow(APIAction(depends_on='root', producer_key='root'))
        self.workflows.cancelWorkflow(root)
        advanceWorkers(self.workflows)
        self.workflows.progressActiveState()
        self.assertEqual(self.workflows.workflowStatus(consumer), ActionStatus.CANCELED)
        self.assertEqual(self.workflows.workflowStatus(circular), ActionStatus.CANCELED)
        with self.assertRaisesRegex(ValueError, 'restart its producers first'):
            self.workflows.restartWorkflow(blocked)
        self.assertEqual(self.workflows.workflowStatus(blocked), ActionStatus.CANCELED)
        self.workflows.restartWorkflow(root)
        self.assertEqual(self.workflows.workflowStatus(consumer), ActionStatus.PENDING)

    def test_remote_resubmission_has_fresh_name_and_recovers_accepted_submission_once(self):
        """Keep old failed remote work discoverable while recovering only the new execution's name."""
        workflow_id = self.workflows.enqueueWorkflow(HarnessGlobusTransfer())
        advanceWorkers(self.workflows)
        self.workflows.startWorkflows([workflow_id])
        self.harness.status_by_api_key['transfer-1'] = 'FAILED'
        advanceWorkers(self.workflows)
        self.workflows.progressActiveState(force_poll=True)
        old_name = next(iter(self.harness.by_name))
        self.workflows.restartWorkflow(workflow_id)
        manager = self.workflows.getManager(ActionClass.TRANSFER)
        manager._test_crash_at = 'remote_submission_completed'
        with self.assertRaises(SimulatedCrash):
            advanceWorkers(self.workflows)
            self.workflows.startWorkflows([workflow_id])
        self.assertEqual(self.harness.submission_count, 2)
        with self.workflows.conn as conn:
            name = conn.execute('SELECT submission_name FROM transfers WHERE action_id = 1').fetchone()[0]
        self.assertNotEqual(old_name, name)
        self.workflows.conn.close()
        recovered = self.openDatabase()
        self.assertEqual(recovered.getManager(ActionClass.TRANSFER).queryRecordedStatus(1)[1], 'ACTIVE')
        self.assertEqual(self.harness.submission_count, 2)
        self.harness.status_by_api_key['transfer-2'] = 'SUCCEEDED'
        advanceWorkers(recovered)
        recovered.progressActiveState(force_poll=True)
        self.assertEqual(recovered.workflowStatus(workflow_id), ActionStatus.COMPLETED)

    def test_restart_crash_boundaries_preserve_or_commit_the_entire_reset(self):
        """Crash after record removal or restart commit; reopen and check state and remote effects."""
        for boundary in ('restart_action_record_reset', 'workflow_restart_records_reset', 'workflow_restart_persisted'):
            with self.subTest(boundary=boundary):
                workflow_id = self.workflows.enqueueWorkflow(HarnessGlobusTransfer())
                advanceWorkers(self.workflows)
                self.workflows.startWorkflows([workflow_id])
                key = f'transfer-{self.harness.submission_count}'
                self.harness.status_by_api_key[key] = 'FAILED'
                advanceWorkers(self.workflows)
                self.workflows.progressActiveState(force_poll=True)
                action_id = self.workflows.listWorkflowActions(workflow_id)[0]['action_id']
                count = self.harness.submission_count
                self.workflows._test_crash_at = boundary
                with self.assertRaises(SimulatedCrash):
                    self.workflows.restartWorkflow(workflow_id)
                self.workflows.conn.close()
                self.workflows = self.openDatabase()
                committed = boundary == 'workflow_restart_persisted'
                self.assertEqual(self.workflows.workflowStatus(workflow_id), ActionStatus.PENDING if committed else ActionStatus.FAILED)
                manager = self.workflows.getManager(ActionClass.TRANSFER)
                self.assertEqual(manager.hasAction(action_id), not committed)
                self.assertEqual(self.harness.submission_count, count)
                if committed:
                    advanceWorkers(self.workflows)
                    self.workflows.startWorkflows([workflow_id])
                    self.assertEqual(self.harness.submission_count, count + 1)
                    self.workflows.cancelWorkflow(workflow_id)

    def test_process_death_rolls_back_or_commits_replacements_before_execution(self):
        """Kill real child processes before/after restart commit and verify durable definitions/effects."""
        context = multiprocessing.get_context('spawn')
        for boundary in ('restart_action_record_reset', 'workflow_restart_persisted'):
            with self.subTest(boundary=boundary):
                output = self.root / boundary
                workflow_id = self.workflows.enqueueWorkflow(APIAction([WriteFile('local', str(self.root), 'fails')]))
                advanceWorkers(self.workflows)
                self.workflows.startWorkflows([workflow_id])
                action_id = self.workflows.listWorkflowActions(workflow_id)[0]['action_id']
                self.workflows.conn.close()
                process = context.Process(target=restart_and_exit,
                    args=(str(self.path), workflow_id, action_id, str(output), boundary))
                process.start()
                process.join(10)
                if process.is_alive():
                    process.kill()
                    process.join()
                    self.fail('Restart crash child did not terminate')
                self.assertEqual(process.exitcode, 41)
                self.workflows = self.openDatabase()
                committed = boundary == 'workflow_restart_persisted'
                self.assertEqual(self.workflows.workflowStatus(workflow_id), ActionStatus.PENDING if committed else ActionStatus.FAILED)
                self.assertFalse(output.exists())
                definition = self.workflows.getActionDetails(action_id).definition
                self.assertEqual(definition.operations[0].path, str(output) if committed else str(self.root))
                if committed:
                    advanceWorkers(self.workflows)
                    self.workflows.startWorkflows([workflow_id])
                    advanceWorkers(self.workflows)
                    self.workflows.progressActiveState()
                    self.assertEqual(output.read_text(), 'repaired')
                    self.assertEqual(self.workflows.workflowStatus(workflow_id), ActionStatus.COMPLETED)

    def test_late_dependency_cancellation_completion_restores_on_progress(self):
        """A consumer still canceling at producer restart is restored once cancellation finishes."""
        root = self.workflows.enqueueWorkflow(APIAction(producer_key='root'))
        child = self.workflows.enqueueWorkflow([HarnessGlobusTransfer(), APIAction(depends_on='root')])
        advanceWorkers(self.workflows)
        self.workflows.startWorkflows([child])
        self.harness.failed_cancellation_count = 1
        with self.assertRaises(RuntimeError):
            self.workflows.cancelWorkflow(root)
        self.assertEqual(self.workflows.workflowStatus(child), ActionStatus.CANCELING)
        self.workflows.restartWorkflow(root)
        self.assertEqual(self.workflows.workflowStatus(child), ActionStatus.CANCELING)
        advanceWorkers(self.workflows)
        self.workflows.progressActiveState()
        self.assertEqual(self.harness.cancellation_count, 1)
        self.assertEqual(self.workflows.workflowStatus(child), ActionStatus.PENDING)
        self.assertIsNone(self.workflows.workflowState(child)['cancellation_reason'])
        self.assertEqual(self.harness.submission_count, 1)

    def test_restoration_savepoint_preserves_explicit_restart_when_consumer_cannot_reset(self):
        """Roll back a partial automatic-restoration batch without undoing the explicit restart."""
        root = self.workflows.enqueueWorkflow(APIAction(producer_key='root'))
        children = [self.workflows.enqueueWorkflow(APIAction(depends_on='root')) for _ in range(2)]
        self.workflows.cancelWorkflow(root)
        manager = self.workflows.getManager(ActionClass.API)
        original_reset = manager.resetActionForRestart

        def reset_or_defer(action_id, conn):
            """Reset action_id (int) using conn (SQLite connection); return None.

            Simulate a finishing last-consumer worker by raising RuntimeError.
            """
            if action_id == 3:
                raise RuntimeError('consumer is still finishing')
            original_reset(action_id, conn)

        with patch.object(manager, 'resetActionForRestart', side_effect=reset_or_defer):
            self.workflows.restartWorkflow(root)
        self.assertEqual(self.workflows.workflowStatus(root), ActionStatus.PENDING)
        self.assertTrue(all(self.workflows.workflowStatus(wid) == ActionStatus.CANCELED for wid in children))
        advanceWorkers(self.workflows)
        self.workflows.progressActiveState()
        self.assertTrue(all(self.workflows.workflowStatus(wid) == ActionStatus.PENDING for wid in children))

    def test_restart_rejects_a_worker_still_finishing_without_deadlock(self):
        """Wait until a real worker records failure, then reject restart until its thread finishes."""
        recorded, finish = threading.Event(), threading.Event()
        workflows = WorkflowData(self.root / 'thread.sqlite', max_workflows_active=0)
        self.addCleanup(workflows.conn.close)
        self.addCleanup(workflows.stopWorkers)
        self.addCleanup(finish.set)
        manager = workflows.getManager(ActionClass.API)
        execute = manager._executeAction

        def execute_then_wait(action_id):
            """Execute action_id (int), signal its stored failure, and delay thread completion."""
            execute(action_id)
            recorded.set()
            finish.wait(5)

        workflow_id = workflows.enqueueWorkflow(APIAction([WriteFile('local', str(self.root), 'cannot write directory')]))
        with patch.object(manager, '_executeAction', side_effect=execute_then_wait):
            advanceWorkers(workflows)
            workflows.startWorkflows([workflow_id])
            self.assertTrue(recorded.wait(3))
            advanceWorkers(workflows)
            workflows.progressActiveState()
            with self.assertRaisesRegex(RuntimeError, 'still running'):
                workflows.restartWorkflow(workflow_id)
            self.assertEqual(workflows.workflowStatus(workflow_id), ActionStatus.FAILED)
            finish.set()
            deadline = time.monotonic() + 3
            while True:
                try:
                    workflows.restartWorkflow(workflow_id)
                    break
                except RuntimeError:
                    if time.monotonic() >= deadline:
                        raise
                    time.sleep(.01)
        self.assertEqual(workflows.workflowStatus(workflow_id), ActionStatus.PENDING)

    def test_tool_restarts_canceled_workflow_with_typed_replacements(self):
        """Validate JSON action-ID replacements and return a PENDING receipt through function discovery."""
        workflow_id = self.workflows.enqueueWorkflow(APIAction(producer_key='ready'))
        self.workflows.cancelWorkflow(workflow_id)
        registry = FunctionRegistry(self.workflows)
        for arguments in ({}, {'workflow_id': True}, {'workflow_id': workflow_id, 'replacements': {'0': {'type': 'api'}}},
                          {'workflow_id': workflow_id, 'replacements': {'not-an-id': {'type': 'api'}}},
                          {'workflow_id': workflow_id, 'replacements': {'1': {'type': 'unknown'}}}):
            with self.assertRaises(ValidationError):
                registry.invoke(self.workflows, 'mcp', 'restart_workflow', arguments)
        result, _ = registry.invoke(self.workflows, 'mcp', 'restart_workflow', {
            'workflow_id': workflow_id, 'replacements': {'1': {'type': 'api', 'producer_key': 'ready', 'operations': []}}})
        self.assertEqual(result, {'workflow_id': workflow_id, 'workflow_status': 'PENDING'})
        with self.assertRaises(FunctionError) as caught:
            registry.invoke(self.workflows, 'mcp', 'restart_workflow', {'workflow_id': workflow_id})
        self.assertEqual(caught.exception.code, 'workflow_restart_rejected')


if __name__ == '__main__':
    unittest.main()
