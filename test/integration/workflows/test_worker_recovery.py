"""Bounded action-worker recovery with real threads, durable state and fake compute effects."""

from contextlib import closing
from pathlib import Path
import sqlite3
import tempfile
import threading
import time
import unittest
from unittest.mock import Mock, patch

from amscjobmanager import logging as manager_logging
from amscjobmanager import async_action_manager
from amscjobmanager.action_manager import ActionStatus
from amscjobmanager.actions_base import ActionClass
from amscjobmanager.api_actions import APIAction, WriteFile
from amscjobmanager.database import DatabaseFailed
from amscjobmanager.compute_actions import ExecuteJobComputeAction
from amscjobmanager.manager_functions import FunctionError
from amscjobmanager.server.functions import FunctionRegistry
from amscjobmanager.workflow_data import WorkflowData


class WorkerRecoveryTests(unittest.TestCase):
    """Preserve execution intent through repeated worker defects without duplicating provider jobs."""

    def setUp(self):
        """Initialize isolated persistent storage, logging and a named fake compute provider."""
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.path = self.root / 'workers.sqlite'
        self.remote = {}
        self.remote_status = 'queued'
        self.logs = []
        self.enterContext(patch.object(manager_logging, 'wfman_log_func', self.logs.append))
        self.enterContext(patch.object(manager_logging, 'api_log_func', Mock()))
        self.enterContext(patch('amscjobmanager.api_general.queryMachineStatus', return_value=True))
        self.submit = self.enterContext(patch('amscjobmanager.compute_actions.executeJob', side_effect=self.submitJob))
        self.enterContext(patch('amscjobmanager.compute_action_manager.findJobByName',
                                side_effect=lambda machine, name, *, api_impl=None, submitted_at=None: self.remote.get(name)))
        self.enterContext(patch('amscjobmanager.compute_action_manager.getJobState', side_effect=lambda *args, **kwargs: {'state': self.remote_status}))
        self.cancel = self.enterContext(patch('amscjobmanager.compute_action_manager.cancelJob'))
        self.workflows = self.openDatabase()
        self.action = ExecuteJobComputeAction(machine='local', account='', queue='', time='60', nodes=1,
            executable='/bin/true', arguments=[], rundir=str(self.root), ranks_per_node=1, gpus_per_rank=0)

    def submitJob(self, *args, **kwargs):
        """Accept provider args/kwargs and return a stable ID for its persisted name (str)."""
        key = f'job-{len(self.remote) + 1}'
        self.remote[kwargs['name']] = key
        return key

    def openDatabase(self):
        """Open self.path with real workers; return WorkflowData with cleanup and no automatic starts."""
        workflows = WorkflowData(self.path, _test_auto_start=False, poll_freq=.02)
        for manager in workflows.action_man.values():
            manager.worker_retry_delay = 0
        self.addCleanup(workflows.conn.close)
        self.addCleanup(workflows.stopWorkers)
        return workflows

    def waitFor(self, condition, workflows=None):
        """Wait up to three seconds for condition() (bool), optionally progressing workflows.

        condition is a no-argument callable; workflows is WorkflowData or None.
        Return None on success, fail the test on timeout. Sleep between checks
        to allow real workers and completion callbacks to finish running.
        """
        deadline = time.monotonic() + 3
        while not condition():
            if time.monotonic() >= deadline:
                self.fail('Worker recovery condition timed out')
            if workflows is not None:
                workflows.progress()
            time.sleep(.005)

    def test_three_worker_failures_suspend_without_failing_workflow_and_explicit_retry_recovers(self):
        """Bound repeated scheduling-worker defects; expose suspension and resume through MCP.

        No provider submission may occur until the defect is removed and the
        user explicitly retries recovery. An unrelated API workflow still runs.
        """
        manager = self.workflows.getManager(ActionClass.COMPUTE)
        workflow_id = self.workflows.enqueueWorkflow(self.action)
        with patch.object(manager, '_executeAction', side_effect=RuntimeError('persistent worker defect')) as execute:
            self.workflows.startWorkflows([workflow_id])
            for dispatcher in self.workflows.action_man.values():
                dispatcher.progress()
            self.waitFor(lambda: manager.getActionDetails(1).execution.worker_recovery_suspended)
            self.waitFor(lambda: all(worker.future.done() for worker in manager._action_workers.values()))
            for _ in range(5):
                self.workflows.progress()
            self.assertEqual(execute.call_count, 3)
            self.assertEqual(self.workflows.workflowStatus(workflow_id), ActionStatus.ACTIVE)
            self.assertEqual(self.workflows.headActionStatus(workflow_id), ActionStatus.SCHEDULING)
            other = self.workflows.enqueueWorkflow(APIAction([WriteFile('local', str(self.root / 'other'), 'done')]))
            self.workflows.startWorkflows([other])
            for dispatcher in self.workflows.action_man.values():
                dispatcher.progress()
            self.waitFor(lambda: self.workflows.workflowStatus(other) == ActionStatus.COMPLETED, self.workflows)
        self.submit.assert_not_called()
        registry = FunctionRegistry(self.workflows)
        info, _ = registry.invoke(self.workflows, 'mcp', 'get_action_info', {'action_id': 1})
        execution = info['result']['execution']
        self.assertEqual(execution['consecutive_worker_failures'], 3)
        self.assertTrue(execution['worker_recovery_suspended'])
        self.assertIn('persistent worker defect', execution['worker_error'])
        self.assertIsNotNone(execution['last_worker_failure'])
        self.assertEqual(len(execution['worker_failures']), 3)
        self.assertEqual({failure['phase'] for failure in execution['worker_failures']}, {'execution'})
        self.assertEqual(execution['worker_error'], execution['worker_failures'][-1]['error'])
        self.assertEqual(execution['last_worker_failure'], execution['worker_failures'][-1]['timestamp'])
        result, _ = registry.invoke(self.workflows, 'mcp', 'retry_action_worker', {'action_id': 1})
        self.assertFalse(result['result']['execution']['worker_recovery_suspended'])
        self.waitFor(lambda: manager.queryRecordedStatus(1)[0] == ActionStatus.ACTIVE, self.workflows)
        self.assertEqual(self.submit.call_count, 1)
        self.assertEqual(manager.getActionDetails(1).execution.consecutive_worker_failures, 0)
        self.assertTrue(any('recovery suspended' in line for line in self.logs))

    def test_delay_and_suspension_are_local_to_manager_instance(self):
        """Enforce a session's delay/limit, then recover automatically with a fresh manager.

        Reopening retains the scheduling intent but forgets diagnostics and the
        exhausted retry budget. The recovered action submits exactly one job.
        """
        manager = self.workflows.getManager(ActionClass.COMPUTE)
        manager.worker_retry_delay = .1
        workflow_id = self.workflows.enqueueWorkflow(self.action)
        with patch.object(manager, '_executeAction', side_effect=RuntimeError('defect')) as execute:
            self.workflows.startWorkflows([workflow_id])
            for dispatcher in self.workflows.action_man.values():
                dispatcher.progress()
            self.waitFor(lambda: any('failed (attempt 1/3)' in line for line in self.logs))
            worker = manager._action_workers[1]
            execution = manager.getActionDetails(1).execution
            self.assertEqual(execution.worker_failures, [])
            self.assertEqual(execution.consecutive_worker_failures, 0)
            self.assertFalse(execution.worker_recovery_suspended)
            self.assertFalse(worker.future.done())
            # Neither reading status nor an early-poll request shortens retry backoff.
            for _ in range(4):
                manager.queryRecordedStatus(1, force_update=True)
            self.assertEqual(execute.call_count, 1)
            self.waitFor(lambda: manager.getActionDetails(1).execution.worker_recovery_suspended)
            self.waitFor(lambda: all(worker.future.done() for worker in manager._action_workers.values()))
            self.assertEqual(execute.call_count, 3)
        self.submit.assert_not_called()
        self.workflows.stopWorkers()
        self.workflows.conn.close()
        self.workflows = self.openDatabase()
        manager = self.workflows.getManager(ActionClass.COMPUTE)
        self.waitFor(lambda: manager.queryRecordedStatus(1)[0] == ActionStatus.ACTIVE, self.workflows)
        execution = manager.getActionDetails(1).execution
        self.assertEqual(execution.consecutive_worker_failures, 0)
        self.assertIsNone(execution.worker_error)
        self.assertIsNone(execution.last_worker_failure)
        self.assertFalse(execution.worker_recovery_suspended)
        self.submit.assert_called_once()

    def test_worker_diagnostics_need_no_database_writes(self):
        """Recover worker errors on read-only SQLite without poisoning shared storage.

        Pause a real worker until its intent commits, then enable query_only and
        make execution raise. Three attempts must suspend recovery without SQL
        writes; inspection and budget reset must also work against read-only storage.
        """
        action = APIAction([])
        workflow_id = self.workflows.enqueueWorkflow(action)
        manager = self.workflows.getManager(ActionClass.API)
        entered, release = threading.Event(), threading.Event()
        self.addCleanup(release.set)

        def fail_worker(action_id):
            """Pause execution for positive action_id (int), then raise a worker error."""
            entered.set()
            if not release.wait(2):
                raise RuntimeError('Test did not release the action worker')
            raise RuntimeError('memory-only diagnostic')

        with patch.object(manager, '_executeAction', side_effect=fail_worker):
            self.workflows.startWorkflows([workflow_id])
            for dispatcher in self.workflows.action_man.values():
                dispatcher.progress()
            self.assertTrue(entered.wait(2))
            with self.workflows.conn as conn:
                conn.execute('PRAGMA query_only = ON')
                changes = conn.total_changes
            release.set()
            self.waitFor(lambda: manager.getActionDetails(1).execution.worker_recovery_suspended)
            self.waitFor(lambda: all(worker.future.done() for worker in manager._action_workers.values()))
        execution = manager.getActionDetails(1).execution
        self.assertTrue(execution.worker_recovery_suspended)
        self.assertEqual(execution.action_status, 'SCHEDULING')
        self.assertIn('memory-only diagnostic', execution.worker_error)
        snapshot = manager._getWorkerFailures(1)
        snapshot.clear()
        self.assertEqual(manager.getActionDetails(1).execution.consecutive_worker_failures, 3)
        # Accept a replacement that returns without SQL writes, proving that
        # suspension removal and derived inspection fields remain memory-only.
        with patch.object(manager, '_executeAction', return_value=None):
            manager.retryActionWorker(1)
            self.waitFor(lambda: all(worker.future.done() for worker in manager._action_workers.values()))
        execution = manager.getActionDetails(1).execution
        self.assertEqual(execution.worker_failures, [])
        self.assertEqual(execution.consecutive_worker_failures, 0)
        self.assertIsNone(execution.worker_error)
        self.assertIsNone(self.workflows.conn.failure)
        with self.workflows.conn as conn:
            self.assertEqual(conn.total_changes, changes)

    def test_committed_progress_does_not_replenish_the_three_attempt_budget(self):
        """Suspend after three failed invocations despite a new committed cursor each time.

        Four API operations create distinct files. Fail immediately after each
        of the first three checkpoints; autonomous retries must resume at the
        next operation, then suspend before writing the fourth file. Explicit
        retry finishes that same sequence without replaying checkpointed effects.
        """
        paths = [self.root / f'checkpoint-{index}' for index in range(4)]
        action = APIAction([WriteFile('local', str(path), str(index)) for index, path in enumerate(paths)])
        workflow_id = self.workflows.enqueueWorkflow(action)
        manager = self.workflows.getManager(ActionClass.API)
        checkpoints = []

        def fail_after_checkpoint(point):
            """Raise at point (str) after committing each of the first three API cursors."""
            if point in [f'api_operation_{index}_checkpoint_persisted' for index in range(3)]:
                checkpoints.append(point)
                raise RuntimeError('failure after durable progress')

        with patch.object(manager, '_maybeSimulateCrash', side_effect=fail_after_checkpoint):
            self.workflows.startWorkflows([workflow_id])
            for dispatcher in self.workflows.action_man.values():
                dispatcher.progress()
            self.waitFor(lambda: manager.getActionDetails(1).execution.worker_recovery_suspended)
            self.waitFor(lambda: all(worker.future.done() for worker in manager._action_workers.values()))
        execution = manager.getActionDetails(1).execution
        self.assertEqual(execution.next_operation, 3)
        self.assertEqual(execution.action_status, 'SCHEDULING')
        self.assertEqual(len(checkpoints), 3)
        self.assertEqual([path.read_text() for path in paths[:3]], ['0', '1', '2'])
        self.assertFalse(paths[3].exists())
        paths[0].write_text('preserve completed operation')
        manager.retryActionWorker(1)
        self.waitFor(lambda: manager.queryRecordedStatus(1)[0] == ActionStatus.COMPLETED)
        self.assertEqual(paths[0].read_text(), 'preserve completed operation')
        self.assertEqual(paths[3].read_text(), '3')
        self.assertEqual(manager.getActionDetails(1).execution.consecutive_worker_failures, 0)

    def test_failure_after_remote_acceptance_recovers_same_submission_and_settles_wallet(self):
        """Fail after acceptance before storing its ID; recover by name and debit/refund once."""
        manager = self.workflows.getManager(ActionClass.COMPUTE)
        manager.setWalletEnabled('local', True)
        manager.rechargeWallet('local', 1)
        manager.worker_retry_delay = 30
        workflow_id = self.workflows.enqueueWorkflow(self.action)
        original_hook = manager._maybeSimulateCrash

        def fail_after_acceptance(point):
            """Raise at point (str) after acceptance; otherwise run the original crash hook."""
            if point == 'remote_submission_completed':
                raise RuntimeError('cannot record accepted submission')
            original_hook(point)

        with patch.object(manager, '_maybeSimulateCrash', side_effect=fail_after_acceptance):
            self.workflows.startWorkflows([workflow_id])
            for dispatcher in self.workflows.action_man.values():
                dispatcher.progress()
            self.waitFor(lambda: any('failed (attempt 1/3)' in line for line in self.logs))
            self.workflows.stopWorkers()
            self.waitFor(lambda: all(worker.future.done() for worker in manager._action_workers.values()))
        self.assertEqual(self.submit.call_count, 1)
        self.assertIsNone(manager.getActionDetails(1).execution.api_key)
        self.assertEqual(self.workflows.headActionStatus(workflow_id), ActionStatus.SCHEDULING)
        # Reopen before the accepted ID is recorded. The provider still retains
        # its side effect and name, and the wallet reservation must survive.
        self.workflows.stopWorkers()
        self.workflows.conn.close()
        self.workflows = self.openDatabase()
        manager = self.workflows.getManager(ActionClass.COMPUTE)
        self.assertIsNone(manager.getActionDetails(1).execution.worker_error)
        self.waitFor(lambda: manager.queryRecordedStatus(1)[0] == ActionStatus.ACTIVE, self.workflows)
        self.assertEqual(manager.getActionDetails(1).execution.api_key, 'job-1')
        self.assertEqual(self.submit.call_count, 1)
        self.assertAlmostEqual(manager.getWallets('local')['local']['reserved_node_hours'], 1 / 60)
        self.remote_status = 'completed'
        self.waitFor(lambda: self.workflows.workflowStatus(workflow_id) == ActionStatus.COMPLETED, self.workflows)
        self.assertEqual(manager.getWallets('local')['local']['reserved_node_hours'], 0)
        self.assertEqual(manager.getActionDetails(1).execution.consecutive_worker_failures, 0)

    def test_active_and_provider_held_workers_recover_without_workflowdata_progression(self):
        """Retry LIVE-worker execution in the same thread without provider resubmission.

        Fail one orchestration sleep, then wait for provider polling to resume
        without asking WorkflowData to maintain supervision. Retain the failure
        messages in logs; inspection stays empty because no loop was exhausted.
        """
        for provider_status in ('queued', 'held'):
            with self.subTest(provider_status=provider_status):
                self.remote_status = provider_status
                workflow_id = self.workflows.enqueueWorkflow(self.action)
                action_id = self.workflows.listWorkflowActions(workflow_id)[0]['action_id']
                manager = self.workflows.getManager(ActionClass.COMPUTE)
                self.workflows.startWorkflows([workflow_id])
                for dispatcher in self.workflows.action_man.values():
                    dispatcher.progress()
                self.waitFor(lambda: manager.getActionDetails(action_id).execution.api_key is not None)
                worker = manager._action_workers[action_id]
                original_sleep = async_action_manager.sleepCurrentThreadWorker
                failed, resumed = threading.Event(), threading.Event()
                manager.worker_retry_delay = .02

                def fail_once(timeout):
                    """Fail the first worker sleep (timeout seconds), then signal resumed polling."""
                    if not failed.is_set():
                        failed.set()
                        raise RuntimeError('worker loop defect')
                    resumed.set()
                    original_sleep(timeout)

                with patch.object(async_action_manager, 'sleepCurrentThreadWorker', side_effect=fail_once):
                    manager.queryRecordedStatus(action_id, force_update=True)
                    self.assertTrue(resumed.wait(2))
                self.assertIs(manager._action_workers[action_id], worker)
                self.assertEqual(manager.getActionDetails(action_id).execution.worker_failures, [])
                self.assertEqual(self.submit.call_count, workflow_id)
                self.assertEqual(manager.getActionDetails(action_id).execution.api_status, provider_status)
                self.remote_status = 'completed'
                manager.queryRecordedStatus(action_id, force_update=True)
                self.waitFor(lambda: manager.queryRecordedStatus(action_id)[0] == ActionStatus.COMPLETED)
                self.waitFor(lambda: manager._action_workers[action_id].future.done())
                self.assertEqual(manager.getActionDetails(action_id).execution.consecutive_worker_failures, 0)
                self.workflows.progress()
                self.assertEqual(self.workflows.workflowStatus(workflow_id), ActionStatus.COMPLETED)

    def test_cancellation_worker_failures_suspend_and_explicit_retry_finishes_cancellation(self):
        """Bound cancellation-worker defects, retain CANCELING and stop the same provider job on retry."""
        workflow_id = self.workflows.enqueueWorkflow(self.action)
        manager = self.workflows.getManager(ActionClass.COMPUTE)
        with patch.object(manager, '_completeCancellation', side_effect=RuntimeError('cancellation worker defect')) as cancel:
            self.workflows.startWorkflows([workflow_id])
            for dispatcher in self.workflows.action_man.values():
                dispatcher.progress()
            self.waitFor(lambda: manager.queryRecordedStatus(1)[0] == ActionStatus.ACTIVE, self.workflows)
            self.workflows.cancelWorkflow(workflow_id)
            self.waitFor(lambda: manager.getActionDetails(1).execution.worker_recovery_suspended, self.workflows)
            self.waitFor(lambda: all(worker.future.done() for worker in manager._action_workers.values()))
            self.assertEqual(cancel.call_count, 3)
            self.assertEqual(self.workflows.workflowStatus(workflow_id), ActionStatus.CANCELING)
            self.assertEqual(manager.queryRecordedStatus(1)[0], ActionStatus.CANCELING)
        manager.retryActionWorker(1)
        self.waitFor(lambda: self.workflows.workflowStatus(workflow_id) == ActionStatus.CANCELED, self.workflows)
        self.cancel.assert_called_once()
        self.submit.assert_called_once()
        self.assertEqual(manager.getActionDetails(1).execution.consecutive_worker_failures, 0)

    def test_cancel_bypasses_suspended_execution_recovery(self):
        """A new user cancellation remains possible when execution recovery has exhausted its budget."""
        workflow_id = self.workflows.enqueueWorkflow(self.action)
        manager = self.workflows.getManager(ActionClass.COMPUTE)
        with patch.object(manager, '_executeAction', side_effect=RuntimeError('worker defect')):
            self.workflows.startWorkflows([workflow_id])
            for dispatcher in self.workflows.action_man.values():
                dispatcher.progress()
            self.waitFor(lambda: manager.getActionDetails(1).execution.worker_recovery_suspended)
            self.waitFor(lambda: all(worker.future.done() for worker in manager._action_workers.values()))
            self.workflows.cancelWorkflow(workflow_id)
            self.waitFor(lambda: self.workflows.workflowStatus(workflow_id) == ActionStatus.CANCELED, self.workflows)
        self.submit.assert_not_called()
        self.cancel.assert_not_called()
        self.assertFalse(manager.getActionDetails(1).execution.worker_recovery_suspended)

    def test_api_checkpoint_failure_retries_saved_cursor_then_suspends(self):
        """Retain an API cursor after bookkeeping failure and skip earlier checkpointed effects on retry."""
        first, second = self.root / 'first', self.root / 'second'
        workflow_id = self.workflows.enqueueWorkflow(APIAction([
            WriteFile('local', str(first), 'first'), WriteFile('local', str(second), 'second')]))
        manager = self.workflows.getManager(ActionClass.API)

        manager.worker_retry_delay = .03

        def fail_checkpoint(point):
            """Raise for point (str) after the second effect but before its cursor commits."""
            if point == 'api_operation_1_completed':
                raise RuntimeError('checkpoint persistence defect')

        with patch.object(manager, '_maybeSimulateCrash', side_effect=fail_checkpoint):
            self.workflows.startWorkflows([workflow_id])
            for dispatcher in self.workflows.action_man.values():
                dispatcher.progress()
            self.waitFor(lambda: any('failed (attempt 1/3)' in line for line in self.logs))
            first.write_text('preserve checkpointed output')
            self.waitFor(lambda: manager.getActionDetails(1).execution.worker_recovery_suspended)
            self.waitFor(lambda: all(worker.future.done() for worker in manager._action_workers.values()))
        details = manager.getActionDetails(1).execution
        self.assertEqual(details.next_operation, 1)
        self.assertEqual(details.action_status, 'SCHEDULING')
        self.assertIsNone(details.error)
        self.assertEqual(first.read_text(), 'preserve checkpointed output')
        self.workflows.stopWorkers()
        self.workflows.conn.close()
        self.workflows = self.openDatabase()
        manager = self.workflows.getManager(ActionClass.API)
        # A new manager automatically resumes at the durable cursor, with no
        # retained suspension or diagnostic from the previous instance.
        self.assertIsNone(manager.getActionDetails(1).execution.worker_error)
        self.waitFor(lambda: self.workflows.workflowStatus(workflow_id) == ActionStatus.COMPLETED, self.workflows)
        self.assertEqual(first.read_text(), 'preserve checkpointed output')
        self.assertEqual(second.read_text(), 'second')
        self.assertEqual(manager.getActionDetails(1).execution.consecutive_worker_failures, 0)

    def test_storage_failure_after_acceptance_preserves_remote_identity_for_reopening(self):
        """Fail the accepted-ID write in real SQLite, then recover the same remote task once.

        No worker-failure diagnostic write is attempted after storage fails.
        Durable SCHEDULING/name/attempt state survives, preserving its wallet
        reservation and preventing a duplicate provider submission on reopening.
        """
        workflow_id = self.workflows.enqueueWorkflow(self.action)
        owner = self.workflows.getManager(ActionClass.COMPUTE)
        owner.setWalletEnabled('local', True)
        owner.rechargeWallet('local', 1)

        def make_storage_readonly(point):
            """Set query_only at point (str) after remote acceptance but before saving its ID."""
            if point == 'remote_submission_completed':
                with self.workflows.conn as conn:
                    conn.execute('PRAGMA query_only = ON')

        with patch.object(owner, '_maybeSimulateCrash', side_effect=make_storage_readonly), \
                patch.object(owner, '_recordWorkerFailures', wraps=owner._recordWorkerFailures) as record:
            try:
                self.workflows.startWorkflows([workflow_id])
                for dispatcher in self.workflows.action_man.values():
                    dispatcher.progress()
            except DatabaseFailed:
                # The worker may fail storage before the caller copies status.
                pass
            self.waitFor(lambda: self.workflows.conn.failure is not None)
            self.waitFor(lambda: all(worker.future.done() for worker in owner._action_workers.values()))
            record.assert_not_called()
        self.submit.assert_called_once()
        with self.assertRaises(DatabaseFailed):
            self.workflows.progress()
        self.workflows.stopWorkers()
        self.workflows.conn.close()
        with closing(sqlite3.connect(self.path)) as conn:
            self.assertEqual(conn.execute('SELECT action_status, api_key, submission_attempts '
                                          'FROM computes_execution').fetchone(), ('SCHEDULING', None, 1))
            self.assertEqual(conn.execute('SELECT settled FROM compute_wallet_actions').fetchone()[0], 0)
        self.workflows = self.openDatabase()
        owner = self.workflows.getManager(ActionClass.COMPUTE)
        self.waitFor(lambda: owner.queryRecordedStatus(1)[0] == ActionStatus.ACTIVE, self.workflows)
        self.assertEqual(owner.getActionDetails(1).execution.api_key, 'job-1')
        self.submit.assert_called_once()
        self.assertAlmostEqual(owner.getWallets('local')['local']['reserved_node_hours'], 1 / 60)

    def test_storage_failure_after_cancellation_recovers_settlement_without_canceling_again(self):
        """Stop after remote cancellation but before settlement; reopen and refund exactly once."""
        with patch('amscjobmanager.compute_action_manager.time.time', return_value=1000):
            workflow_id = self.workflows.enqueueWorkflow(self.action)
            owner = self.workflows.getManager(ActionClass.COMPUTE)
            owner.setWalletEnabled('local', True)
            owner.rechargeWallet('local', 1)
            self.workflows.startWorkflows([workflow_id])
            for dispatcher in self.workflows.action_man.values():
                dispatcher.progress()
            self.waitFor(lambda: owner.queryRecordedStatus(1)[0] == ActionStatus.ACTIVE, self.workflows)

            def cancel_remote(*args, **kwargs):
                """Mark the fake provider task canceled for arbitrary cancellation args; return None."""
                self.remote_status = 'canceled'

            def fail_settlement(point):
                """Set query_only at point (str) after provider cancellation but before settlement."""
                if point == 'remote_cancellation_completed':
                    with self.workflows.conn as conn:
                        conn.execute('PRAGMA query_only = ON')

            with patch.object(owner, '_maybeSimulateCrash', side_effect=fail_settlement), \
                    patch('amscjobmanager.compute_action_manager.cancelJob', side_effect=cancel_remote) as cancel:
                execution = owner._action_workers[1]
                self.workflows.cancelWorkflow(workflow_id)
                execution.future.result(timeout=2)
                owner.progress()
                self.waitFor(lambda: self.workflows.conn.failure is not None)
                self.waitFor(lambda: all(worker.future.done() for worker in owner._action_workers.values()))
                self.workflows.stopWorkers()
                self.workflows.conn.close()
                with closing(sqlite3.connect(self.path)) as conn:
                    self.assertEqual(conn.execute('SELECT workflow_status FROM workflows').fetchone()[0], 'CANCELING')
                    self.assertEqual(conn.execute('SELECT action_status FROM computes_execution').fetchone()[0], 'CANCELING')
                    self.assertEqual(conn.execute('SELECT settled FROM compute_wallet_actions').fetchone()[0], 0)
                self.workflows = self.openDatabase()
                owner = self.workflows.getManager(ActionClass.COMPUTE)
                self.waitFor(lambda: self.workflows.workflowStatus(workflow_id) == ActionStatus.CANCELED, self.workflows)
                cancel.assert_called_once()
            self.submit.assert_called_once()
            self.assertEqual(owner.getWallets('local')['local']['reserved_node_hours'], 0)
            self.assertAlmostEqual(owner.getWallets('local')['local']['available_node_hours'], 1)

    def test_cancellation_and_shutdown_interrupt_execution_retry_waits(self):
        """Interrupt execution backoff for cancellation or shutdown without a second attempt."""
        for cancel in (True, False):
            with self.subTest(cancel=cancel):
                workflows = self.workflows
                # Cancel the first action before testing shutdown on the next;
                # both belong to this single manager/database instance.
                workflow_id = workflows.enqueueWorkflow(self.action)
                action_id = workflows.listWorkflowActions(workflow_id)[0]['action_id']
                manager = workflows.getManager(ActionClass.COMPUTE)
                manager.worker_retry_delay = 30
                with patch.object(manager, '_executeAction', side_effect=RuntimeError('execution retry wait')) as execute:
                    workflows.startWorkflows([workflow_id])
                    for owner in workflows.action_man.values():
                        owner.progress()
                    self.waitFor(lambda: any(f'Action worker {action_id} failed (attempt 1/3)' in line for line in self.logs))
                    if cancel:
                        workflows.cancelWorkflow(workflow_id)
                        self.waitFor(lambda: manager.queryRecordedStatus(action_id)[0] == ActionStatus.CANCELED, workflows)
                    else:
                        manager.stopWorkers()
                    self.waitFor(lambda: all(worker.future.done() for worker in manager._action_workers.values()))
                    execute.assert_called_once()
                self.assertEqual(manager.queryRecordedStatus(action_id)[0],
                                 ActionStatus.CANCELED if cancel else ActionStatus.SCHEDULING)
        self.submit.assert_not_called()
        self.cancel.assert_not_called()

    def test_retry_rejects_healthy_unknown_and_terminal_actions(self):
        """Explicit recovery retry cannot reset healthy work or act as a workflow restart."""
        workflow_id = self.workflows.enqueueWorkflow(APIAction())
        self.workflows.startWorkflows([workflow_id])
        for owner in self.workflows.action_man.values():
            owner.progress()
        manager = self.workflows.getManager(ActionClass.API)
        self.waitFor(lambda: manager.queryRecordedStatus(1)[0] == ActionStatus.COMPLETED)
        with self.assertRaises(ValueError):
            manager.retryActionWorker(1)
        with self.assertRaises(ValueError):
            manager.retryActionWorker(999)
        registry = FunctionRegistry(self.workflows)
        with self.assertRaises(FunctionError) as caught:
            registry.invoke(self.workflows, 'mcp', 'retry_action_worker', {'action_id': 1})
        self.assertEqual(caught.exception.code, 'worker_recovery_retry_rejected')


if __name__ == '__main__':
    unittest.main()
