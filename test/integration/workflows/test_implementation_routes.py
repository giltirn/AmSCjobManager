"""Exercise route selection, persistence, and recovery with a pre-selector database."""

import os
import pickle
import sqlite3
import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from amscjobmanager import WorkflowData, api_general as api, local_api
from amscjobmanager.action_manager import ActionStatus
from amscjobmanager.actions_base import ActionClass
from amscjobmanager.api_actions import APIAction, WriteFile
from amscjobmanager.api_implementations import iri, spoof
from amscjobmanager.compute_actions import ExecuteJobComputeAction
from amscjobmanager.workflow import workflow_adapter
from support.action_manager_helpers import DirectAPIActions, DirectComputeActions


class ImplementationRouteTests(unittest.TestCase):
    def test_spoof_is_the_only_process_wide_override(self):
        """Import with the override unset or SPOOF, and reject the former IRI mode."""
        program = (
            "from amscjobmanager.api_general import resolveMachineImplementation; "
            "print(resolveMachineImplementation('local', api_impl='exec'))"
        )
        environment = os.environ.copy()
        environment.pop("AMSC_JOB_MANAGER_API_IMPL", None)
        default = subprocess.run([sys.executable, "-c", program], env=environment, text=True,
                                 capture_output=True, check=True, timeout=10)
        self.assertEqual(default.stdout.strip(), "exec")
        environment["AMSC_JOB_MANAGER_API_IMPL"] = "SPOOF"
        spoofed = subprocess.run([sys.executable, "-c", program], env=environment, text=True,
                                 capture_output=True, check=True, timeout=10)
        self.assertEqual(spoofed.stdout.strip(), "spoof")
        environment["AMSC_JOB_MANAGER_API_IMPL"] = "IRI"
        rejected = subprocess.run([sys.executable, "-c", program], env=environment, text=True,
                                  capture_output=True, timeout=10)
        self.assertNotEqual(rejected.returncode, 0)
        self.assertIn("AMSC_JOB_MANAGER_API_IMPL must be unset or set to SPOOF", rejected.stderr)

    def test_ambiguous_submission_and_independent_operation_routes(self):
        """Reject ambiguity atomically, then store each API operation's selected route."""
        with patch.object(local_api, '_mpi_launcher', 'mpiexec'):
            workflows = WorkflowData(_test_auto_start=False)
            self.addCleanup(workflows.conn.close)
            original = WriteFile('local', '/tmp/test-route', 'content')
            with self.assertRaisesRegex(ValueError, r'stage 1.*operation 1.*exec, mpi'):
                workflows.enqueueWorkflow(APIAction([original]))
            self.assertEqual(workflows.listWorkflows(), [])
            workflows.enqueueWorkflow(APIAction([
                WriteFile('local', original.path, original.content, api_impl='exec'),
                WriteFile('any-machine', original.path, original.content, api_impl='spoof'),
            ]))
            stored = workflows.getActionDetails(1).definition
            self.assertEqual([operation.api_impl for operation in stored.operations], ['exec', 'spoof'])
            self.assertIsNone(original.api_impl)

    def test_spoof_selection_and_process_override(self):
        """Keep real routes discoverable while SPOOF mode overrides execution."""
        with patch.object(iri, 'executeJob', side_effect=AssertionError('Reached real submission')), \
             patch.object(local_api, '_mpi_launcher', 'mpiexec'), \
             patch.object(spoof, 'executeJob', return_value='simulated-job') as submit:
            args = ('unconfigured-machine', '/bin/true', [], 1, 1, 0, '60', '', '', '/tmp')
            self.assertEqual(api.executeJob(*args, api_impl='spoof'), 'simulated-job')
            with patch.object(api.globals, 'spoof_enabled', True):
                self.assertEqual(api.getMachineImplementations('LOCAL'), ['exec', 'mpi'])
                self.assertEqual(api.getMachineImplementations('perlmutter'), ['iri'])
                self.assertEqual(api.getMachineImplementations('unconfigured-machine'), [])
                self.assertEqual(api.executeJob(*args, api_impl='iri'), 'simulated-job')
                self.assertEqual(api.executeJob(*args, api_impl='slurm'), 'simulated-job')
            self.assertEqual(submit.call_count, 3)

    def test_local_execution_and_mpi_batch_translation(self):
        """Distinguish direct and MPI launches, including one rank and a quoted launcher path."""
        with patch.object(local_api, '_mpi_launcher', '/tmp/path with spaces/mpiexec'), \
             patch.object(local_api, '_startLocalJob', return_value='local-job') as start:
            args = ('local', '/bin/true', [], 1, 1, 0, '60', '', '', '/tmp')
            with self.assertRaisesRegex(ValueError, 'exec, mpi'):
                api.executeJob(*args)
            with self.assertRaisesRegex(TypeError, 'use_mpi'):
                api.executeJob(*args, api_impl='exec', use_mpi=True)
            api.executeJob(*args, api_impl='exec')
            self.assertIn('\n/bin/true ||', start.call_args.args[0])
            api.executeJob(*args, api_impl='mpi')
            self.assertIn("'/tmp/path with spaces/mpiexec' -n 1 /bin/true", start.call_args.args[0])
            batch = ('local', '<MPIEXEC> -n 1 /bin/true', 1, 1, 0, '60', '', '', '/tmp')
            api.executeBatchJobCompat(*batch, api_impl='mpi')
            self.assertEqual(start.call_args.args[0], "'/tmp/path with spaces/mpiexec' -n 1 /bin/true")
            api.executeBatchJobCompat(*batch, api_impl='exec')
            self.assertEqual(start.call_args.args[0], '<MPIEXEC> -n 1 /bin/true')

    def test_transfer_schema_rejects_implementation_selector(self):
        """Keep the machine implementation selector out of the collection transfer schema."""
        with self.assertRaisesRegex(ValueError, r'globus_transfer\.api_impl'):
            workflow_adapter.validate_python([{
                'type': 'globus_transfer', 'source_endpoint': 'from', 'source_path': '/file',
                'dest_endpoint': 'to', 'dest_path': '/destination', 'api_impl': 'spoof',
            }])

    def test_reopen_old_database_and_preserve_new_compute_routes(self):
        """Migrate old in-flight work and API operations before recovery, preserving new routes."""
        factories = {ActionClass.COMPUTE: DirectComputeActions, ActionClass.API: DirectAPIActions}
        with TemporaryDirectory() as directory, \
             patch.object(local_api, '_mpi_launcher', None), \
             patch.object(local_api, 'getJobState', return_value={'state': 'active'}) as poll, \
             patch.object(local_api, 'cancelJob') as cancel:
            database = Path(directory) / 'workflows.sqlite'
            workflows = WorkflowData(database, _test_action_manager_factories=factories)
            action = ExecuteJobComputeAction('local', '', '', '60', '/bin/true', [], 1, 0, nodes=1, rundir='/tmp')
            workflow_id = workflows.enqueueWorkflow(action)
            workflows.startWorkflows([workflow_id])
            computes = workflows.getManager(ActionClass.COMPUTE)
            with patch.object(local_api, 'executeCommand', return_value='legacy-job'):
                computes.progress()
            workflows._syncWorkflowStatuses()
            output = Path(directory) / 'legacy-output'
            operation = WriteFile('local', str(output), 'legacy data')
            api_action = APIAction([operation])
            api_workflow = workflows.enqueueWorkflow(api_action)
            workflows.conn.close()

            # Restore the former table/view shape and a pickle without an api_impl field.
            vars(action).pop('api_impl')
            vars(operation).pop('api_impl')
            connection = sqlite3.connect(database)
            with connection:
                for table in ('computes', 'transfers'):
                    connection.execute(f'DROP VIEW {table}_execution')
                    connection.execute(f'CREATE VIEW {table}_execution AS SELECT e.*, a.workflow_id, '
                                       'a.action_status, a.details FROM '
                                       f'{table} e JOIN workflow_action_records a USING (action_id)')
                connection.execute('ALTER TABLE actions DROP COLUMN api_impl')
                connection.execute('UPDATE actions SET details = ? WHERE action_id = 1', (pickle.dumps(action),))
                connection.execute('UPDATE actions SET details = ? WHERE action_id = 2', (pickle.dumps(api_action),))
                connection.execute('PRAGMA user_version = 0')
            connection.close()

            local_api.configureMPILauncher('mpiexec')
            # Interrupt the migration after updating the compute row. The
            # column, route updates and version must all roll back together.
            with patch('amscjobmanager.action_manager._ser',
                       side_effect=[pickle.dumps(action), RuntimeError('Interrupted migration')]):
                with self.assertRaisesRegex(RuntimeError, 'Interrupted migration'):
                    WorkflowData(database, _test_action_manager_factories=factories)
            connection = sqlite3.connect(database)
            try:
                self.assertEqual(connection.execute('PRAGMA user_version').fetchone()[0], 0)
                self.assertNotIn('api_impl', {column[1] for column in connection.execute('PRAGMA table_info(actions)')})
            finally:
                connection.close()

            restored = WorkflowData(database, _test_action_manager_factories=factories)
            self.addCleanup(restored.conn.close)
            self.assertEqual(restored.getActionDetails(1).definition.api_impl, 'mpi')
            restored.getManager(ActionClass.COMPUTE).queryRecordedStatus(1, force_update=True)
            restored.cancelWorkflow(workflow_id)
            restored.progress()
            poll.assert_called_with('legacy-job')
            cancel.assert_called_once_with('legacy-job')
            self.assertEqual(restored.workflowStatus(workflow_id), ActionStatus.CANCELED)
            self.assertEqual(restored.getActionDetails(2).definition.operations[0].api_impl, 'exec')
            restored.startWorkflows([api_workflow])
            restored.progress()
            self.assertEqual(output.read_text(), 'legacy data')

            exec_action = ExecuteJobComputeAction('local', '', '', '60', '/bin/true', [], 1, 0,
                                                  nodes=1, rundir='/tmp', api_impl='exec')
            next_workflow = restored.enqueueWorkflow(exec_action)
            restored.conn.close()
            reopened = WorkflowData(database, _test_action_manager_factories=factories)
            self.addCleanup(reopened.conn.close)
            self.assertEqual(reopened.listWorkflowActions(next_workflow)[0]['action_id'], 3)
            self.assertEqual(reopened.getActionDetails(3).definition.api_impl, 'exec')
            reopened.startWorkflows([next_workflow])
            with patch.object(local_api, 'executeCommand', return_value='pinned-job') as submit, \
                 patch('amscjobmanager.compute_action_manager.getJobState', wraps=api.getJobState) as query:
                reopened.getManager(ActionClass.COMPUTE).progress()
            self.assertEqual(submit.call_args.args[0], ['/bin/true'])
            query.assert_called_with('local', 'pinned-job', api_impl='exec')

    def test_backfill_routes_without_a_configured_launcher(self):
        """Pin multi-rank legacy compute to MPI and preserve saved choices on a second reopen."""
        with TemporaryDirectory() as directory, patch.object(local_api, '_mpi_launcher', None):
            database = Path(directory) / 'workflows.sqlite'
            workflows = WorkflowData(database)
            workflow_id = workflows.enqueueWorkflow([
                ExecuteJobComputeAction('local', '', '', '60', '/bin/true', [], ranks, 0,
                                        nodes=1, rundir='/tmp', api_impl='exec')
                for ranks in (1, 2)
            ])
            single_id, multi_id = (action['action_id'] for action in workflows.listWorkflowActions(workflow_id))
            workflows.conn.close()

            # Recreate a database with the route column present but empty.
            with sqlite3.connect(database) as connection:
                for action_id in (single_id, multi_id):
                    details = connection.execute('SELECT details FROM actions WHERE action_id = ?',
                                                 (action_id,)).fetchone()[0]
                    definition = pickle.loads(details)
                    vars(definition).pop('api_impl')
                    connection.execute('UPDATE actions SET api_impl = NULL, details = ? WHERE action_id = ?',
                                       (pickle.dumps(definition), action_id))
                connection.execute('PRAGMA user_version = 0')
            connection.close()

            restored = WorkflowData(database)
            self.addCleanup(restored.conn.close)
            self.assertEqual(restored.getActionDetails(single_id).definition.api_impl, 'exec')
            multi = restored.getActionDetails(multi_id).definition
            self.assertEqual(multi.api_impl, 'mpi')
            with self.assertRaisesRegex(ValueError, 'mpi_launcher'):
                multi.queryResourceStatus()
            restored.conn.close()

            # A new launcher configuration does not reinterpret migrated routes.
            local_api.configureMPILauncher('mpiexec')
            reopened = WorkflowData(database)
            self.addCleanup(reopened.conn.close)
            self.assertEqual(reopened.getActionDetails(single_id).definition.api_impl, 'exec')
            self.assertTrue(reopened.getActionDetails(multi_id).definition.queryResourceStatus())

    def test_rename_preserves_implementations_in_version_one_database(self):
        """Reopen records written with the old impl column and serialized fields."""
        with TemporaryDirectory() as directory, patch.object(local_api, '_mpi_launcher', 'mpiexec'):
            database = Path(directory) / 'workflows.sqlite'
            workflows = WorkflowData(database)
            workflow_id = workflows.enqueueWorkflow([
                ExecuteJobComputeAction('local', '', '', '60', '/bin/true', [], 1, 0,
                                        nodes=1, rundir='/tmp', api_impl='exec'),
                APIAction([WriteFile('local', '/tmp/unused', 'data', api_impl='mpi')]),
            ])
            compute_id, api_id = (record['action_id'] for record in workflows.listWorkflowActions(workflow_id))
            compute, api_action = (workflows.getActionDetails(action_id).definition
                                   for action_id in (compute_id, api_id))
            workflows.conn.close()

            # Restore the old schema and serialized field names. The selected
            # implementations differ from what fresh inference would choose.
            for record in (compute, api_action.operations[0]):
                vars(record)['impl'] = vars(record).pop('api_impl')
            connection = sqlite3.connect(database)
            try:
                with connection:
                    for table in ('computes', 'transfers'):
                        connection.execute(f'DROP VIEW {table}_execution')
                    connection.execute('ALTER TABLE actions RENAME COLUMN api_impl TO impl')
                    for table in ('computes', 'transfers'):
                        connection.execute(f'CREATE VIEW {table}_execution AS SELECT e.*, a.workflow_id, '
                                           'a.action_status, a.details, a.impl FROM '
                                           f'{table} e JOIN workflow_action_records a USING (action_id)')
                    connection.executemany('UPDATE actions SET details = ? WHERE action_id = ?',
                                           [(pickle.dumps(compute), compute_id), (pickle.dumps(api_action), api_id)])
                    connection.execute('PRAGMA user_version = 1')
            finally:
                connection.close()

            restored = WorkflowData(database)
            self.addCleanup(restored.conn.close)
            self.assertEqual(restored.getActionDetails(compute_id).definition.api_impl, 'exec')
            self.assertEqual(restored.getActionDetails(api_id).definition.operations[0].api_impl, 'mpi')
            with restored.conn as connection:
                self.assertEqual(connection.execute('PRAGMA user_version').fetchone()[0], 2)
