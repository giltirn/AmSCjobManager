"""Exercise resource admission with persistent action rows and simulated providers."""

import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from amscjobmanager.action_manager import ActionStatus, SimulatedCrash
from amscjobmanager.actions_base import ActionClass
from amscjobmanager.api_actions import APIAction
from amscjobmanager.compute_action_manager import ComputeActionFilter
from amscjobmanager.compute_actions import ExecuteJobComputeAction
from amscjobmanager.globus_transfer_action import GlobusTransfer
from amscjobmanager.iri_api.globus import special_globus_endpoints
from amscjobmanager.manager_config_models import ManagerConfig, ResourceLimits
from amscjobmanager.workflow_data import WorkflowData
from support.action_manager_helpers import DirectComputeActions, DirectGlobusActions


class ResourceLimitsTests(unittest.TestCase):
    """Inspect admission separately from worker execution and use real SQLite state."""

    def test_compute_and_api_share_local_capacity_while_other_machines_progress(self):
        """Cap local compute and API together, then admit a later stage after the slot frees."""
        limits = ManagerConfig.model_validate({
            'iri_implementations': {}, 'sandbox_directories': {},
            'resource_limits': {'compute': {'LOCAL': 1}, 'default_compute': 2},
        }).resource_limits
        workflows = WorkflowData(resource_limits=limits)
        self.addCleanup(workflows.conn.close)

        def compute(machine):
            """Return a one-node ComputeAction targeting machine (str)."""
            return ExecuteJobComputeAction(machine, '', '', '60', '/bin/true', [], 1, 0, rundir='/tmp', nodes=1)

        first = workflows.enqueueWorkflow(compute('local'))
        api = workflows.enqueueWorkflow(APIAction())
        remote = [workflows.enqueueWorkflow(compute('other')) for _ in range(3)]
        workflows.startWorkflows([first, api, *remote])
        computes = workflows.getManager(ActionClass.COMPUTE)
        api_manager = workflows.getManager(ActionClass.API)
        self.assertTrue(computes._admitAction(1))
        self.assertFalse(api_manager._admitAction(2))
        self.assertTrue(computes._admitAction(3))
        self.assertTrue(computes._admitAction(4))
        self.assertFalse(computes._admitAction(5))
        workflows._syncWorkflowStatuses()
        self.assertEqual(workflows.workflowStatus(first), ActionStatus.ACTIVE)
        self.assertEqual(workflows.workflowStatus(api), ActionStatus.PENDING)
        self.assertEqual(workflows.headActionStatus(api, return_api_status=True), (ActionStatus.WAITING, 'RESOURCE_LIMIT'))

        # The compute listing exposes the manager hold without a provider record.
        held = computes.listActiveAndPastComputeActions(
            ComputeActionFilter(machine='OTHER', statuses=['WAITING'], api_status='RESOURCE_LIMIT')).result
        self.assertEqual([(item.workflow_id, item.api_status, item.submission_attempts) for item in held],
                         [(remote[-1], 'RESOURCE_LIMIT', 0)])

        # Cancellation intent keeps the local slot occupied until settlement.
        self.assertEqual(computes.requestCancellation(1), ActionStatus.CANCELING)
        self.assertFalse(api_manager._admitAction(2))
        computes._reconcileCancelingAction(1)
        self.assertTrue(api_manager._admitAction(2))
        api_manager._executeAction(2)
        self.assertEqual(workflows.headActionStatus(api), ActionStatus.COMPLETED)

    def test_globus_requires_both_collection_slots_and_deduplicates_aliases(self):
        """Share UUID and alias limits and admit a transfer that has two free endpoints."""
        workflows = WorkflowData(resource_limits=ResourceLimits(default_transfers=1))
        self.addCleanup(workflows.conn.close)
        collection = '12345678-1234-1234-1234-123456789abc'
        with patch.dict(special_globus_endpoints, {'fixture-endpoint': collection}):
            first = workflows.enqueueWorkflow(GlobusTransfer(collection.upper(), '/out', 'fixture-endpoint', '/in'))
            source_blocked = workflows.enqueueWorkflow(GlobusTransfer('other', '/out', collection, '/in'))
            dest_blocked = workflows.enqueueWorkflow(GlobusTransfer('fixture-endpoint', '/out', 'another', '/in'))
            independent = workflows.enqueueWorkflow(GlobusTransfer('other', '/out', 'another', '/in'))
            workflows.startWorkflows([first, source_blocked, dest_blocked, independent])
            transfers = workflows.getManager(ActionClass.TRANSFER)
            self.assertTrue(transfers._admitAction(1))
            self.assertFalse(transfers._admitAction(2))
            self.assertFalse(transfers._admitAction(3))
            self.assertTrue(transfers._admitAction(4))
        with workflows.conn as conn:
            self.assertEqual([tuple(row) for row in conn.execute(
                'SELECT action_id, resource_key FROM action_resources ORDER BY action_id, resource_key')],
                [(1, collection), (4, 'another'), (4, 'other')])

    def test_recovery_preserves_occupied_slot_after_admission_before_dispatch(self):
        """Recover one durable reservation while keeping the next same-pool action waiting."""
        with tempfile.TemporaryDirectory() as temporary, \
             patch('amscjobmanager.api_general.queryMachineStatus', return_value=False):
            database = Path(temporary) / 'limits.sqlite'
            limits = ResourceLimits(default_compute=1)
            factories = {ActionClass.COMPUTE: DirectComputeActions, ActionClass.TRANSFER: DirectGlobusActions}
            workflows = WorkflowData(database, resource_limits=limits, _test_action_manager_factories=factories)
            try:
                action = ExecuteJobComputeAction('local', '', '', '60', '/bin/true', [], 1, 0, rundir='/tmp', nodes=1)
                first, second = workflows.enqueueWorkflow(action), workflows.enqueueWorkflow(action)
                workflows.startWorkflows([first, second])
                manager = workflows.getManager(ActionClass.COMPUTE)
                manager._test_crash_at = 'action_intent_persisted'
                with self.assertRaises(SimulatedCrash):
                    manager._admitAction(1)
            finally:
                workflows.conn.close()
            recovered = WorkflowData(database, resource_limits=limits, _test_action_manager_factories=factories)
            try:
                self.assertEqual(recovered.headActionStatus(first), ActionStatus.SCHEDULING)
                self.assertEqual(recovered.headActionStatus(second, return_api_status=True),
                                 (ActionStatus.WAITING, 'RESOURCE_LIMIT'))
                with recovered.conn as conn:
                    self.assertEqual(conn.execute('SELECT COUNT(*) FROM action_resources').fetchone()[0], 1)
            finally:
                recovered.conn.close()


if __name__ == '__main__':
    unittest.main()
