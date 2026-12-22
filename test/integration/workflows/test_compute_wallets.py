"""Compute budget admission, estimated usage, and crash-safe settlement.

Run: python test/run_tests.py integration --pattern test_compute_wallets.py -v
The deterministic tests use the existing synchronous supervision adapter and a
fake provider. Integration coverage separately uses real action-worker threads.
"""

from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import sqlite3
import tempfile
import time
import unittest
from unittest.mock import patch

from support.action_manager_helpers import startWorkflows
from support.action_manager_helpers import advanceWorkers
from support.action_manager_helpers import DirectComputeActions
from amscjobmanager.action_info import WorkerFailure
from amscjobmanager.action_manager import ActionStatus, SimulatedCrash, _unser
from amscjobmanager.api_implementations import iri
from amscjobmanager.actions_base import ActionClass
from amscjobmanager.compute_actions import ExecuteJobComputeAction
from amscjobmanager.manager_config_models import ResourceLimits
from amscjobmanager.workflow_data import WorkflowData
from amscjobmanager.manager import WorkflowManager


class ComputeWalletTests(unittest.TestCase):
    """Exercise real persistence and accounting against controlled provider effects."""

    def setUp(self):
        """Create an isolated database, virtual clock, and named remote-job registry."""
        self.enterContext(patch.dict(iri.MACHINE_IMPLEMENTATIONS, {'other': 'nersc'}))
        temporary = self.enterContext(tempfile.TemporaryDirectory())
        self.path = Path(temporary) / 'wallet.sqlite'
        self.now = 1000
        self.remote = {}
        self.status = 'queued'
        self.enterContext(patch('amscjobmanager.workflow_data.ComputeActions', DirectComputeActions))
        self.enterContext(patch('amscjobmanager.compute_action_manager.time.time', side_effect=lambda: self.now))
        self.enterContext(patch('amscjobmanager.api_general.queryMachineStatus', return_value=True))
        self.submit = self.enterContext(patch('amscjobmanager.compute_actions.executeJob', side_effect=self.submitJob))
        self.enterContext(patch('amscjobmanager.compute_action_manager.findJobByName',
                                side_effect=lambda machine, name, *, api_impl=None, submitted_at=None: self.remote.get(name)))
        self.poll = self.enterContext(patch('amscjobmanager.compute_action_manager.getJobState', side_effect=lambda *args, **kwargs: {'state': self.status}))
        self.cancel = self.enterContext(patch('amscjobmanager.compute_action_manager.cancelJob'))
        self.workflows = self.openDatabase()

    def submitJob(self, *args, **kwargs):
        """Accept provider args/kwargs, save its deterministic name, and return a job ID str."""
        key = f'job-{len(self.remote) + 1}'
        self.remote[kwargs['name']] = key
        return key

    def openDatabase(self, crash_at=None, resource_limits=None):
        """Recover self.path and refresh the compute-manager fixture.

        crash_at (str | None) selects a simulated crash. Return WorkflowData with
        registered cleanup; set self.computes to its recovered compute manager.
        resource_limits (ResourceLimits | None) supplies admission limits.
        """
        workflows = WorkflowData(self.path, _test_crash_at=crash_at, poll_freq=float('inf'), resource_limits=resource_limits)
        self.computes = workflows.getManager(ActionClass.COMPUTE)
        self.computes.scheduling_retry_delay = 0
        self.addCleanup(workflows.conn.close)
        return workflows

    def enqueue(self, nodes=2, seconds=100):
        """Queue a fake compute request with nodes/seconds (positive int); return workflow ID."""
        return self.workflows.enqueueWorkflow(ExecuteJobComputeAction(
            machine='local', account='', queue='', time=str(seconds), nodes=nodes,
            executable='/bin/true', arguments=[], rundir='/tmp', ranks_per_node=1,
            gpus_per_rank=0))

    def test_restart_keeps_settled_usage_and_reserves_again(self):
        """Retain the old execution's charge and reserve the restarted compute job anew.

        Use a virtual ten-second execution to settle a failed job. Restart must
        preserve the available balance until the new submission reserves its
        full request, without reusing settled accounting or provider identity.
        """
        self.computes.setWalletEnabled('local', True)
        self.computes.rechargeWallet('local', 1)
        workflow_id = self.enqueue(nodes=2, seconds=60)
        self.status = 'active'
        advanceWorkers(self.workflows)
        startWorkflows(self.workflows, [workflow_id])
        old_name = next(iter(self.remote))
        self.now += 10
        self.status = 'failed'
        advanceWorkers(self.workflows)
        self.workflows.progress(force_poll=True)
        balance = self.computes.getWallets('local')['local']['available_node_hours']
        self.assertAlmostEqual(balance, 1 - 20 / 3600)
        # Crash after deleting settled execution/accounting records but before
        # updating workflow state: the entire deletion must roll back.
        self.workflows._test_crash_at = 'restart_action_record_reset'
        with self.assertRaises(SimulatedCrash):
            self.workflows.restartWorkflow(workflow_id)
        self.workflows.conn.close()
        self.workflows = self.openDatabase()
        self.assertAlmostEqual(self.computes.getWallets('local')['local']['available_node_hours'], balance)
        with self.workflows.conn as conn:
            self.assertEqual(conn.execute('SELECT settled FROM compute_wallet_actions WHERE action_id = 1').fetchone()[0], 1)
        self.workflows.restartWorkflow(workflow_id)
        self.assertAlmostEqual(self.computes.getWallets('local')['local']['available_node_hours'], balance)
        with self.workflows.conn as conn:
            self.assertEqual(conn.execute('SELECT COUNT(*) FROM compute_wallet_actions').fetchone()[0], 0)
        self.status = 'queued'
        advanceWorkers(self.workflows)
        startWorkflows(self.workflows, [workflow_id])
        self.assertEqual(self.submit.call_count, 2)
        self.assertEqual(len(self.remote), 2)
        self.assertNotEqual(next(reversed(self.remote)), old_name)
        self.assertAlmostEqual(self.computes.getWallets('local')['local']['available_node_hours'], balance - 120 / 3600)

    def test_worker_failure_preserves_active_execution_until_canceled(self):
        """A crashed supervisor cannot discard live compute work or an unsettled reservation.

        Inject the unexpected-worker failure path after acceptance. Restart must
        leave all accounting unchanged. Workflow cancellation then resolves the
        existing remote job and settles its wallet before restart becomes valid.
        """
        self.computes.setWalletEnabled('local', True)
        self.computes.rechargeWallet('local', 1)
        workflow_id = self.enqueue()
        advanceWorkers(self.workflows)
        startWorkflows(self.workflows, [workflow_id])
        self.computes._recordWorkerFailures(1, [WorkerFailure(phase='execution', timestamp=int(self.now),
            error='RuntimeError: unexpected supervisor failure') for _ in range(3)])
        advanceWorkers(self.workflows)
        self.workflows.progress()
        before = self.computes.getWallets('local')
        with self.assertRaisesRegex(ValueError, 'Only FAILED or CANCELED'):
            self.workflows.restartWorkflow(workflow_id)
        self.assertEqual(self.computes.getWallets('local'), before)
        self.assertEqual(self.workflows.workflowStatus(workflow_id), ActionStatus.ACTIVE)
        self.workflows.cancelWorkflow(workflow_id)
        self.cancel.assert_called_once()
        self.assertEqual(self.workflows.workflowStatus(workflow_id), ActionStatus.CANCELED)
        self.assertEqual(self.computes.getWallets('local')['local']['reserved_node_hours'], 0)
        self.workflows.restartWorkflow(workflow_id)
        self.assertEqual(self.workflows.workflowStatus(workflow_id), ActionStatus.PENDING)

    def test_shortage_is_visible_and_recharge_resumes_without_attempts(self):
        """Keep unfunded work WAITING, expose its reason, then submit after recharge."""
        self.computes.setWalletEnabled('LOCAL', True)
        workflow = self.enqueue()
        advanceWorkers(self.workflows)
        startWorkflows(self.workflows, [workflow])
        for _ in range(3):
            advanceWorkers(self.workflows)
            self.workflows._syncWorkflowStatuses()
        self.assertEqual(self.workflows.headActionStatus(workflow, return_api_status=True),
                         (ActionStatus.WAITING, 'INSUFFICIENT_WALLET_BALANCE'))
        with self.workflows.conn as conn:
            self.assertEqual(conn.execute('SELECT COUNT(*) FROM computes').fetchone()[0], 0)
        self.submit.assert_not_called()
        # A restart must recheck funding, preserving the reason and zero attempts.
        self.workflows.conn.close()
        self.workflows = self.openDatabase()
        self.assertEqual(self.workflows.headActionStatus(workflow, return_api_status=True)[1],
                         'INSUFFICIENT_WALLET_BALANCE')
        self.computes.rechargeWallet('local', 1)
        advanceWorkers(self.workflows)
        self.workflows._syncWorkflowStatuses()
        self.assertEqual(self.workflows.headActionStatus(workflow, return_api_status=True), (ActionStatus.ACTIVE, 'queued'))
        self.assertAlmostEqual(self.computes.getWallets('local')['local']['available_node_hours'], 3400 / 3600)
        self.assertEqual(self.submit.call_count, 1)
        # The two-node, 100-second request is stored directly in node-hours.
        with self.workflows.conn as conn:
            accounting = conn.execute('SELECT requested_node_hours, reserved_node_hours, used_node_hours FROM compute_wallet_actions').fetchone()
            self.assertAlmostEqual(accounting['requested_node_hours'], 200 / 3600)
            self.assertAlmostEqual(accounting['reserved_node_hours'], 200 / 3600)
            self.assertEqual(accounting['used_node_hours'], 0)
        self.computes._reconcileScheduledAction(1)
        self.assertAlmostEqual(self.computes.getWallets('local')['local']['available_node_hours'], 3400 / 3600)

    def test_unfunded_action_leaves_the_only_slot_for_a_cheaper_job(self):
        """Bypass wallet-blocked work, recover the cheaper job, then release slot and funds together."""
        self.computes.resource_limits = ResourceLimits(default_compute=1)
        self.computes.setWalletEnabled('local', True)
        self.computes.rechargeWallet('local', 100 / 3600)
        expensive, cheap = self.enqueue(seconds=100), self.enqueue(seconds=50)
        self.workflows.startWorkflows([expensive, cheap])
        advanceWorkers(self.workflows)
        self.workflows._syncWorkflowStatuses()
        self.assertEqual(self.workflows.workflowStatus(expensive), ActionStatus.PENDING)
        self.assertEqual(self.workflows.headActionStatus(expensive),
                         ActionStatus.WAITING)
        self.assertEqual(self.workflows.headActionStatus(cheap), ActionStatus.ACTIVE)
        with self.workflows.conn as conn:
            self.assertEqual([row[0] for row in conn.execute('SELECT action_id FROM action_resources')], [2])
            self.assertEqual([row[0] for row in conn.execute('SELECT action_id FROM compute_wallet_actions')], [2])

        # Recovery sees the durable reservation and does not submit/debit again.
        self.workflows.conn.close()
        self.workflows = self.openDatabase(resource_limits=ResourceLimits(default_compute=1))
        self.assertEqual(self.submit.call_count, 1)
        self.assertAlmostEqual(self.computes.getWallets('local')['local']['available_node_hours'], 0)
        self.status = 'completed'
        self.computes._pollAction(2)
        entry = self.computes.getWallets('local')['local']
        self.assertAlmostEqual(entry['available_node_hours'], 100 / 3600)
        self.assertEqual(entry['reserved_node_hours'], 0)

        # After recharge the formerly expensive action can use the released slot.
        self.status = 'queued'
        self.computes.rechargeWallet('local', 100 / 3600)
        advanceWorkers(self.workflows)
        self.assertEqual(self.workflows.headActionStatus(expensive), ActionStatus.ACTIVE)
        self.assertEqual(self.submit.call_count, 2)

    def test_machine_isolation_and_concurrent_admission(self):
        """Race two requests for one reservation; only one can consume the available funds."""
        self.computes.setWalletEnabled('local', True)
        self.computes.rechargeWallet('local', 200 / 3600)
        self.computes.setWalletEnabled('other', True)
        first, second = self.enqueue(), self.enqueue()
        manager = self.computes
        # Release both intents before racing the reservations across threads.
        self.workflows.startWorkflows([first, second])
        with ThreadPoolExecutor(2) as pool:
            admitted = list(pool.map(manager._admitAction, (1, 2)))
        self.assertEqual(sum(admitted), 1)
        for action_id, accepted in enumerate(admitted, start=1):
            if accepted:
                manager._reconcileScheduledAction(action_id)
        states = [manager.queryRecordedStatus(i) for i in (1, 2)]
        self.assertEqual(sum(status == ActionStatus.ACTIVE for status, _ in states), 1)
        self.assertAlmostEqual(self.computes.getWallets('local')['local']['available_node_hours'], 0)
        self.assertEqual(self.submit.call_count, 1)
        self.assertEqual(self.computes.getWallets('other')['other']['available_node_hours'], 0)

    def test_queue_and_held_time_are_free_and_terminal_states_refund(self):
        """Exclude waiting time, then charge observed execution on completion or failure."""
        for terminal in ('completed', 'failed', 'canceled'):
            with self.subTest(terminal=terminal):
                self.computes.setWalletEnabled('local', True)
                self.computes.rechargeWallet('local', 1)
                initial = self.computes.getWallets('local')['local']['available_node_hours']
                workflow = self.enqueue()
                self.status = 'queued'
                advanceWorkers(self.workflows)
                startWorkflows(self.workflows, [workflow])
                action_id = self.workflows.workflowState(workflow)['head_action_id']
                manager = self.computes
                self.now += 1000
                self.status = 'held'
                manager._pollAction(action_id)
                self.now += 1000
                self.status = 'queued'
                manager._pollAction(action_id)
                self.now += 5
                self.status = 'active'
                manager._pollAction(action_id)
                self.now += 10
                self.status = terminal
                manager._pollAction(action_id)
                self.assertAlmostEqual(self.computes.getWallets('local')['local']['available_node_hours'], initial - 30 / 3600)
                manager._pollAction(action_id)
                self.assertAlmostEqual(self.computes.getWallets('local')['local']['available_node_hours'], initial - 30 / 3600)

    def test_cancel_acknowledgment_refunds_and_api_failure_retains_reservation(self):
        """Retry a failed cancellation with funds reserved, then settle on its acknowledgment."""
        self.computes.setWalletEnabled('local', True)
        self.computes.rechargeWallet('local', 1)
        self.status = 'active'
        workflow = self.enqueue()
        advanceWorkers(self.workflows)
        startWorkflows(self.workflows, [workflow])
        self.now += 10
        self.cancel.side_effect = RuntimeError('gateway unavailable')
        with self.assertRaisesRegex(RuntimeError, 'gateway unavailable'):
            self.workflows.cancelWorkflow(workflow)
        self.assertAlmostEqual(self.computes.getWallets('local')['local']['available_node_hours'], 3400 / 3600)
        self.assertEqual(self.workflows.workflowStatus(workflow), ActionStatus.CANCELING)
        self.now += 2
        self.cancel.side_effect = None
        advanceWorkers(self.workflows)
        self.workflows._performPendingCancellations()
        self.assertEqual(self.workflows.workflowStatus(workflow), ActionStatus.CANCELED)
        self.assertAlmostEqual(self.computes.getWallets('local')['local']['available_node_hours'], 3576 / 3600)
        advanceWorkers(self.workflows)
        self.workflows._performPendingCancellations()
        self.assertAlmostEqual(self.computes.getWallets('local')['local']['available_node_hours'], 3576 / 3600)

    def test_disabled_wallet_and_later_enable_do_not_charge_existing_work(self):
        """Leave unbudgeted submissions uncharged and settle old reservations while disabled."""
        workflow = self.enqueue()
        advanceWorkers(self.workflows)
        startWorkflows(self.workflows, [workflow])
        self.assertEqual(self.computes.getWallets(), {})
        with self.workflows.conn as conn:
            self.assertEqual(conn.execute('SELECT COUNT(*) FROM compute_wallet_actions').fetchone()[0], 0)
        self.computes.setWalletEnabled('local', True)
        self.computes.rechargeWallet('local', 1)
        self.now += 20
        self.status = 'completed'
        manager = self.computes
        manager._pollAction(1)
        self.assertAlmostEqual(self.computes.getWallets('local')['local']['available_node_hours'], 1)
        self.status = 'active'
        next_workflow = self.enqueue()
        advanceWorkers(self.workflows)
        startWorkflows(self.workflows, [next_workflow])
        self.computes.setWalletEnabled('local', False)
        self.now += 10
        self.status = 'completed'
        manager._pollAction(2)
        self.assertAlmostEqual(self.computes.getWallets('local')['local']['available_node_hours'], 3580 / 3600)

    def test_enabling_wallet_applies_only_to_actions_waiting_for_admission(self):
        """Keep a previously admitted retry exempt and apply the wallet to the waiting action."""
        self.computes.setWalletEnabled('local', False)
        retrying, pending = self.enqueue(), self.enqueue()
        self.submit.side_effect = RuntimeError('submission rejected')
        startWorkflows(self.workflows, [retrying])
        self.computes.setWalletEnabled('local', True)
        self.submit.side_effect = self.submitJob
        self.now += 1
        advanceWorkers(self.workflows)
        startWorkflows(self.workflows, [pending])
        self.assertEqual(self.workflows.headActionStatus(retrying), ActionStatus.ACTIVE)
        self.assertEqual(self.workflows.headActionStatus(pending, return_api_status=True),
                         (ActionStatus.WAITING, 'INSUFFICIENT_WALLET_BALANCE'))
        self.assertEqual(self.submit.call_count, 2)

        self.computes.rechargeWallet('local', 1)
        advanceWorkers(self.workflows)
        self.workflows._syncWorkflowStatuses()
        self.assertEqual(self.submit.call_count, 3)
        self.assertAlmostEqual(self.computes.getWallets()['local']['available_node_hours'], 1 - 200 / 3600)

    def test_enabling_does_not_charge_a_previously_accepted_uncertain_submission(self):
        """Recover an accepted job after enabling budgeting without reserving funds retroactively."""
        def acceptThenFail(*args, **kwargs):
            """Accept provider args/kwargs, then raise to simulate a lost submission response."""
            self.submitJob(*args, **kwargs)
            raise RuntimeError('response lost')

        self.submit.side_effect = acceptThenFail
        workflow = self.enqueue()
        advanceWorkers(self.workflows)
        startWorkflows(self.workflows, [workflow])
        self.computes.setWalletEnabled('local', True)
        advanceWorkers(self.workflows)
        self.workflows._syncWorkflowStatuses()
        self.assertEqual(self.workflows.headActionStatus(workflow), ActionStatus.ACTIVE)
        self.assertEqual(self.submit.call_count, 1)
        self.assertEqual(self.computes.getWallets()['local']['available_node_hours'], 0)
        with self.workflows.conn as conn:
            self.assertEqual(conn.execute('SELECT COUNT(*) FROM compute_wallet_actions').fetchone()[0], 0)

    def test_unsubmitted_cancellation_and_exhausted_retries_refund_all(self):
        """Release admission when no remote job exists, including cancellation before an attempt."""
        self.computes.setWalletEnabled('local', True)
        self.computes.rechargeWallet('local', 1)
        self.computes._test_crash_at = 'action_intent_persisted'
        workflow = self.enqueue()
        with self.assertRaises(SimulatedCrash):
            advanceWorkers(self.workflows)
            startWorkflows(self.workflows, [workflow])
        self.assertAlmostEqual(self.computes.getWallets('local')['local']['available_node_hours'], 3400 / 3600)
        manager = self.computes
        manager._test_crash_at = None
        self.workflows.cancelWorkflow(workflow)
        self.assertAlmostEqual(self.computes.getWallets('local')['local']['available_node_hours'], 1)
        self.submit.assert_not_called()
        self.submit.side_effect = RuntimeError('submission rejected')
        manager.max_submission_attempts = 1
        second = self.enqueue()
        advanceWorkers(self.workflows)
        startWorkflows(self.workflows, [second])
        self.assertAlmostEqual(self.computes.getWallets('local')['local']['available_node_hours'], 3400 / 3600)
        advanceWorkers(self.workflows)
        self.workflows._syncWorkflowStatuses()
        self.assertEqual(self.workflows.workflowStatus(second), ActionStatus.FAILED)
        self.assertAlmostEqual(self.computes.getWallets('local')['local']['available_node_hours'], 1)

    def test_reservation_and_accepted_submission_recover_without_duplicate_effects(self):
        """Reopen at each admission/submission boundary and check one debit and one remote job."""
        for point in ('wallet_reservation_recorded', 'action_intent_persisted', 'before_remote_submission',
                      'remote_submission_completed', 'remote_id_persisted'):
            with self.subTest(point=point):
                self.workflows.conn.close()
                self.path = self.path.with_name(point + '.sqlite')
                self.remote.clear()
                self.submit.reset_mock()
                self.workflows = self.openDatabase(point)
                self.computes.setWalletEnabled('local', True)
                self.computes.rechargeWallet('local', 1)
                workflow = self.enqueue()
                with self.assertRaises(SimulatedCrash):
                    advanceWorkers(self.workflows)
                    startWorkflows(self.workflows, [workflow])
                self.assertAlmostEqual(self.computes.getWallets('local')['local']['available_node_hours'], 1 if point == 'wallet_reservation_recorded' else 1 - 200 / 3600)
                self.workflows.conn.close()
                self.workflows = self.openDatabase()
                advanceWorkers(self.workflows)
                self.workflows._syncWorkflowStatuses()
                self.assertAlmostEqual(self.computes.getWallets('local')['local']['available_node_hours'], 3400 / 3600)
                self.assertEqual(self.submit.call_count, 1)
                self.assertEqual(len(self.remote), 1)
                self.assertEqual(self.workflows.headActionStatus(workflow), ActionStatus.ACTIVE)

    def test_settlement_crashes_recover_without_double_refund(self):
        """Crash before/after terminal accounting commits, reopen, and check exactly one refund."""
        for point in ('before_status_settlement', 'wallet_settlement_recorded', 'status_settled',
                      'remote_cancellation_completed', 'before_cancellation_settlement', 'cancellation_settled'):
            with self.subTest(point=point):
                self.workflows.conn.close()
                self.path = self.path.with_name(point + '.sqlite')
                self.remote.clear()
                self.workflows = self.openDatabase()
                self.computes.setWalletEnabled('local', True)
                self.computes.rechargeWallet('local', 1)
                self.status = 'active'
                workflow = self.enqueue()
                advanceWorkers(self.workflows)
                startWorkflows(self.workflows, [workflow])
                manager = self.computes
                manager._test_crash_at = point
                self.now += 10
                if 'status' in point or point == 'wallet_settlement_recorded':
                    self.status = 'completed'
                    with self.assertRaises(SimulatedCrash):
                        manager._pollAction(1)
                else:
                    # Model cancellation acceptance persisting at the provider
                    # even if its local status/settlement write never happened.
                    self.cancel.side_effect = lambda *args, **kwargs: setattr(self, 'status', 'canceled')
                    with self.assertRaises(SimulatedCrash):
                        self.workflows.cancelWorkflow(workflow)
                self.workflows.conn.close()
                self.workflows = self.openDatabase()
                self.workflows._progressActiveActions(force_poll=True)
                advanceWorkers(self.workflows)
                self.workflows.progress()
                self.assertAlmostEqual(self.computes.getWallets('local')['local']['available_node_hours'], 3580 / 3600)
                advanceWorkers(self.workflows)
                self.workflows._performPendingCancellations()
                self.assertAlmostEqual(self.computes.getWallets('local')['local']['available_node_hours'], 3580 / 3600)

    def test_uncertain_submission_and_failed_polls_do_not_release_funds(self):
        """Retain a reservation after a lost submission response or failed status query."""
        self.computes.setWalletEnabled('local', True)
        self.computes.rechargeWallet('local', 1)
        def acceptThenFail(*args, **kwargs):
            """Accept captured provider args/kwargs then simulate a lost response; never return."""
            self.submitJob(*args, **kwargs)
            raise RuntimeError('response lost')
        self.submit.side_effect = acceptThenFail
        workflow = self.enqueue()
        advanceWorkers(self.workflows)
        startWorkflows(self.workflows, [workflow])
        self.assertAlmostEqual(self.computes.getWallets('local')['local']['available_node_hours'], 3400 / 3600)
        self.poll.side_effect = RuntimeError('poll unavailable')
        advanceWorkers(self.workflows)
        self.workflows._syncWorkflowStatuses()
        self.assertAlmostEqual(self.computes.getWallets('local')['local']['available_node_hours'], 3400 / 3600)
        self.assertEqual(self.submit.call_count, 1)
        self.poll.side_effect = lambda *args, **kwargs: {'state': self.status}
        advanceWorkers(self.workflows)
        self.workflows._syncWorkflowStatuses()
        self.assertEqual(self.workflows.headActionStatus(workflow), ActionStatus.ACTIVE)

    def test_usage_is_capped_and_local_worker_failure_does_not_refund(self):
        """Cap estimated use at the reservation and retain funds for uncertain remote work."""
        self.computes.setWalletEnabled('local', True)
        self.computes.rechargeWallet('local', 1)
        self.status = 'active'
        first = self.enqueue()
        advanceWorkers(self.workflows)
        startWorkflows(self.workflows, [first])
        self.now += 10000
        self.status = 'completed'
        manager = self.computes
        manager._pollAction(1)
        self.assertAlmostEqual(self.computes.getWallets('local')['local']['available_node_hours'], 3400 / 3600)
        second = self.enqueue()
        self.status = 'active'
        advanceWorkers(self.workflows)
        startWorkflows(self.workflows, [second])
        manager._recordWorkerFailures(2, [WorkerFailure(phase='execution', timestamp=int(self.now),
            error='RuntimeError: local supervision failed') for _ in range(3)])
        self.assertAlmostEqual(self.computes.getWallets('local')['local']['available_node_hours'], 3200 / 3600)
        self.assertEqual(manager.queryRecordedStatus(2)[0], ActionStatus.ACTIVE)
        self.assertAlmostEqual(self.computes.getWallets()['local']['reserved_node_hours'], 200 / 3600)

    def test_fractional_grants_and_large_balances_persist_in_node_hours(self):
        """Preserve sub-second grants and realistic large balances through reserve/refund recovery.

        Work directly in node-hours, including a fractional recharge smaller
        than one node-second. Reopen the database after a completed job and
        verify its available balance and zero outstanding reservation.
        """
        self.computes.rechargeWallet('local', .00001)
        self.assertEqual(self.computes.getWallets()['local']['available_node_hours'], .00001)
        self.computes.rechargeWallet('local', 100000)
        self.computes.setWalletEnabled('local', True)
        initial = self.computes.getWallets()['local']['available_node_hours']
        self.status = 'active'
        workflow = self.enqueue()
        advanceWorkers(self.workflows)
        startWorkflows(self.workflows, [workflow])
        self.assertAlmostEqual(self.computes.getWallets()['local']['available_node_hours'], initial - 200 / 3600)
        self.now += 3
        self.status = 'completed'
        self.computes._pollAction(1)
        self.workflows.conn.close()
        self.workflows = self.openDatabase()
        self.assertAlmostEqual(self.computes.getWallets()['local']['available_node_hours'], initial - 6 / 3600)
        self.assertEqual(self.computes.getWallets()['local']['reserved_node_hours'], 0)

    def test_database_amounts_are_real_and_reject_negative_values(self):
        """Enforce nonnegative node-hour amounts independently of Python input checks.

        Create a funded reservation, confirm SQLite stores REAL values, and try
        negative updates to every monetary column. Each failed transaction must
        preserve the available balance and outstanding reservation.
        """
        self.computes.setWalletEnabled('local', True)
        self.computes.rechargeWallet('local', 1)
        workflow = self.enqueue()
        advanceWorkers(self.workflows)
        startWorkflows(self.workflows, [workflow])
        before = self.computes.getWallets()
        for table, column in (('compute_wallets', 'available_node_hours'),
                              ('compute_wallet_actions', 'requested_node_hours'),
                              ('compute_wallet_actions', 'reserved_node_hours'),
                              ('compute_wallet_actions', 'used_node_hours')):
            with self.subTest(column=column):
                with self.workflows.conn as conn:
                    self.assertEqual(conn.execute(f'SELECT typeof({column}) FROM {table}').fetchone()[0], 'real')
                with self.assertRaises(sqlite3.IntegrityError):
                    with self.workflows.conn as conn:
                        conn.execute(f'UPDATE {table} SET {column} = -1')
        self.assertEqual(self.computes.getWallets(), before)

    def test_wallet_validation_and_query_copy(self):
        """Reject invalid grants and return independent query records without config defaults."""
        for amount in (0, -1, float('nan'), float('inf'), True, '1'):
            with self.subTest(amount=amount), self.assertRaises(ValueError):
                self.computes.rechargeWallet('local', amount)
        self.computes.rechargeWallet('local', 1)
        copied = self.computes.getWallets()
        copied['local']['enabled'] = True
        self.assertFalse(self.computes.getWallets()['local']['enabled'])
        self.assertEqual(self.computes.getWallets('missing'), {})


class ComputeWalletWorkerTests(unittest.TestCase):
    """Use real manager/action threads to exercise a wallet wait and automatic resumption."""

    def test_background_worker_resumes_after_recharge(self):
        """Observe the public wait marker, recharge, then settle completed work without manual steps."""
        with patch('amscjobmanager.api_general.queryMachineStatus', return_value=True), \
             patch('amscjobmanager.compute_actions.executeJob', return_value='remote-id') as submit, \
             patch('amscjobmanager.compute_action_manager.getJobState', return_value={'state': 'completed'}):
            manager = WorkflowManager(poll_freq=.02)
            self.addCleanup(manager.stop, False, close_database=True)
            manager(lambda workflows: workflows.getManager(ActionClass.COMPUTE).setWalletEnabled('local', True))
            workflow = manager(lambda workflows: workflows.enqueueWorkflow(ExecuteJobComputeAction(
                machine='local', account='', queue='', time='60', nodes=1,
                executable='/bin/true', arguments=[], rundir='/tmp', ranks_per_node=1, gpus_per_rank=0)))
            manager.start()
            deadline = time.monotonic() + 8
            while time.monotonic() < deadline:
                status = manager(lambda workflows: workflows.headActionStatus(workflow, return_api_status=True))
                if status[1] == 'INSUFFICIENT_WALLET_BALANCE':
                    break
                time.sleep(.02)
            self.assertEqual(status, (ActionStatus.WAITING, 'INSUFFICIENT_WALLET_BALANCE'))
            submit.assert_not_called()
            manager(lambda workflows: workflows.getManager(ActionClass.COMPUTE).rechargeWallet('local', 1))
            while time.monotonic() < deadline:
                if manager(lambda workflows: workflows.workflowStatus(workflow)) == ActionStatus.COMPLETED:
                    break
                time.sleep(.02)
            self.assertEqual(manager(lambda workflows: workflows.workflowStatus(workflow)), ActionStatus.COMPLETED)
            self.assertEqual(submit.call_count, 1)
            self.assertEqual(manager(lambda workflows: workflows.getManager(ActionClass.COMPUTE).getWallets()['local']['reserved_node_hours']), 0)


if __name__ == '__main__':
    unittest.main()
