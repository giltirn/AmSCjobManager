"""Complete inspection of queued and recorded actions through Python and tool dispatch."""

from dataclasses import fields
import json
import tempfile
import unittest
from unittest.mock import call, patch

from pydantic import ConfigDict, ValidationError
from pydantic_core import PydanticSerializationError
from pydantic.dataclasses import dataclass
from typing import Literal

from amscjobmanager.action_info import (
    ActionInfo, ActionSummaryInfo, ManagedActionDetails, ManagedActionSummary, registerActionSchema, registerActionExecutionSchema,
)
from amscjobmanager import action_info, action_summaries
from amscjobmanager.action_summaries import registerActionSummarySchema
from amscjobmanager.actions_base import ComputeSummary
from amscjobmanager.action_manager import ActionStatus
from amscjobmanager.async_action_manager import AsyncActionExecutionDetails
from amscjobmanager.actions_base import ActionClass
from amscjobmanager.api_actions import APIAction, MakeDirectory, WriteFile
from amscjobmanager.compute_actions import ExecuteBatchScriptComputeAction, ExecuteJobComputeAction
from amscjobmanager.globus_transfer_action import GlobusTransfer
from amscjobmanager.manager_functions import FunctionError
from amscjobmanager.server.functions import FunctionRegistry
from amscjobmanager.workflow import CancellationReason
from amscjobmanager.workflow_data import ActionInfoResult, WorkflowData


@dataclass(config=ConfigDict(extra='forbid'))
class CustomCompute(ExecuteJobComputeAction):
    """An inspectable custom definition carrying an additional string field."""

    note: str = 'custom field'
    type: Literal['custom_inspection'] = 'custom_inspection'


class ActionInfoTests(unittest.TestCase):
    """Inspect real SQLite records without executing actions or contacting providers."""

    def setUp(self):
        """Create inactive workflow storage and representative definitions for every category."""
        self.workflows = WorkflowData(max_workflows_active=0)
        self.addCleanup(self.workflows.conn.close)
        self.compute = ExecuteJobComputeAction(
            machine='local', account='', queue='', time='300', nodes=1,
            executable='/bin/echo', arguments=['all arguments'], rundir='/tmp/<WORKFLOWID>',
            ranks_per_node=1, gpus_per_rank=0, pre_launch='echo pre', post_launch='echo post')
        self.stages = [
            self.compute,
            ExecuteBatchScriptComputeAction(machine='local', account='', queue='', time='300',
                nodes=1, script_body='echo complete script', rundir='/tmp', ranks_per_node=1, gpus_per_rank=0),
            GlobusTransfer('destination', '/out/<WORKFLOWID>', 'source', '/in', source_path_type='filesystem'),
            APIAction([MakeDirectory('local', '/tmp/example'), WriteFile('local', '/tmp/example/data', b'\x00\xff')]),
        ]

    def test_workflow_listing_filters_cancellation_reason(self):
        """Combine reason, ID and status filters for Python and MCP without polling.

        Cancel a producer to create both reason values and leave another
        workflow pending. Exercise every SQL filter combination, omitted/null
        reasons, malformed inputs, and filtering after a requested refresh.
        """
        root = self.workflows.enqueueWorkflow(APIAction(producer_key='root'))
        dependent = self.workflows.enqueueWorkflow(APIAction(depends_on='root'))
        pending = self.workflows.enqueueWorkflow(self.compute)
        self.workflows.cancelWorkflow(root)
        registry = FunctionRegistry(self.workflows)
        for reason, expected in ((CancellationReason.User, root),
                                 (CancellationReason.UnsatisfiableDependency, dependent)):
            for workflow_id in (None, expected):
                for statuses in (None, [ActionStatus.CANCELED]):
                    rows = self.workflows.listWorkflows(workflow_id, statuses, cancellation_reason=reason)
                    self.assertEqual([row['workflow_id'] for row in rows], [expected])
            args = {'cancellation_reason': reason.value, 'statuses': ['CANCELED'], 'refresh': True}
            with patch.object(self.workflows, '_progressActiveActions') as refresh:
                result, _ = registry.invoke(self.workflows, 'mcp', 'list_workflows', args)
            refresh.assert_called_once_with(force_poll=True)
            self.assertEqual([row['workflow_id'] for row in result['result']], [expected])
            self.assertEqual(result['result'][0]['cancellation_reason'], reason.value)
            self.assertEqual(self.workflows.listWorkflows(pending, cancellation_reason=reason), [])
            self.assertEqual(self.workflows.listWorkflows(statuses=[], cancellation_reason=reason), [])
            self.assertEqual(self.workflows.listWorkflows(statuses=ActionStatus.FAILED, cancellation_reason=reason), [])
        for args in ({}, {'cancellation_reason': None}):
            result, _ = registry.invoke(self.workflows, 'mcp', 'list_workflows', args)
            self.assertEqual([row['workflow_id'] for row in result['result']], [root, dependent, pending])
        for invalid in ('user', 'Other', True, ['User']):
            with self.assertRaises(ValidationError):
                registry.invoke(self.workflows, 'mcp', 'list_workflows', {'cancellation_reason': invalid})
        with self.assertRaises(TypeError):
            self.workflows.listWorkflows(cancellation_reason='User')
        with self.assertRaises(FunctionError) as caught:
            registry.invoke(self.workflows, 'mcp', 'list_workflows',
                            {'workflow_id': 999, 'cancellation_reason': 'User'})
        self.assertEqual(caught.exception.code, 'workflow_not_found')

    def test_workflow_action_listing_covers_all_stages_and_recorded_states(self):
        """List mixed stages in order, preferring manager state without polling or mutation.

        Enqueue an unrelated workflow first so action IDs differ from list
        positions and workflow IDs. Create execution records without workers,
        then leave WorkflowData's copied statuses stale deliberately. Keep the
        final API stage pending to exercise the no-manager-record path too.
        """
        self.workflows.enqueueWorkflow(self.compute)
        workflow_id = self.workflows.enqueueWorkflow(self.stages)
        action_ids = [2, 3, 4, 5]
        pending = [dict(action_id=action_id, action_status=ActionStatus.PENDING)
                   for action_id in action_ids]
        self.assertEqual(self.workflows.listWorkflowActions(workflow_id), pending)

        # Each manager owns an independently updated execution status. These
        # fixtures leave the workflow copy PENDING to reproduce the normal lag.
        for action, action_id, category, table, status in zip(
                self.stages, action_ids,
                (ActionClass.COMPUTE, ActionClass.COMPUTE, ActionClass.TRANSFER, ActionClass.API),
                ('computes', 'computes', 'transfers', 'api_actions'),
                (ActionStatus.COMPLETED, ActionStatus.FAILED, ActionStatus.PROVIDER_HELD, ActionStatus.CANCELED)):
            manager = self.workflows.getManager(category)
            with patch.object(manager, '_startExecutionWorker'):
                manager.startOrResumeAction(action, workflow_id, action_id)
            with manager.conn as conn:
                conn.execute(f'UPDATE {table} SET action_status = ? WHERE action_id = ?',
                             (status.name, action_id))
            pending[action_id - 2]['action_status'] = status
            with patch.object(manager, 'queryRecordedStatus', wraps=manager.queryRecordedStatus) as query:
                with self.workflows.conn as conn:
                    changes = conn.total_changes
                result = self.workflows.listWorkflowActions(workflow_id)
                self.assertIn(call(action_id), query.call_args_list)
                self.assertTrue(all(not entry.kwargs for entry in query.call_args_list))
                self.assertEqual(result, pending)
                with self.workflows.conn as conn:
                    self.assertEqual(conn.total_changes, changes)

        # Completing/canceling a workflow must not discard its action history.
        with self.workflows.conn as conn:
            conn.execute("UPDATE workflows SET workflow_status = 'CANCELED' WHERE workflow_id = ?", (workflow_id,))
        self.assertEqual(self.workflows.listWorkflowActions(workflow_id), pending)
        self.assertEqual(self.workflows.listWorkflowActions(1),
                         [dict(action_id=1, action_status=ActionStatus.PENDING)])

    def test_workflow_action_tool_validates_inputs_and_serializes_status_names(self):
        """Discover the typed listing and reject malformed/unknown workflow IDs.

        Compare JSON status names with native enum results for every pending
        category. Both the Python and MCP paths must reject nonexistent workflows.
        """
        workflow_id = self.workflows.enqueueWorkflow(self.stages)
        registry = FunctionRegistry(self.workflows)
        result, _ = registry.invoke(self.workflows, 'mcp', 'list_workflow_actions', {'workflow_id': workflow_id})
        self.assertEqual(result, {'result': [dict(action_id=index + 1, action_status='PENDING') for index in range(4)]})
        definition = next(item for item in registry.describe('mcp') if item.name == 'list_workflow_actions')
        self.assertEqual(definition.input_schema['required'], ['workflow_id'])
        self.assertIn('WorkflowActionStatus', definition.output_schema['$defs'])
        for args in ({}, {'workflow_id': 0}, {'workflow_id': -1}, {'workflow_id': True},
                     {'workflow_id': '1'}, {'workflow_id': 1, 'unexpected': True}):
            with self.assertRaises(ValidationError):
                registry.invoke(self.workflows, 'mcp', 'list_workflow_actions', args)
        with self.assertRaisesRegex(ValueError, 'does not exist'):
            self.workflows.listWorkflowActions(999)
        with self.assertRaises(FunctionError) as caught:
            registry.invoke(self.workflows, 'mcp', 'list_workflow_actions', {'workflow_id': 999})
        self.assertEqual(caught.exception.code, 'workflow_not_found')

    def test_default_summaries_cover_pending_stages_without_side_effects(self):
        """Default MCP reads return typed curated fields for every pending action category.

        Compare both response forms and reject provider calls while inspecting
        future stages. Summaries omit executable/scripts and binary contents;
        both forms retain identical identity, stage, status and execution fields.
        """
        self.workflows.enqueueWorkflow(self.stages)
        registry = FunctionRegistry(self.workflows)
        with self.workflows.conn as conn:
            changes = conn.total_changes
        for index, action in enumerate(self.stages):
            action_id = index + 1
            manager = self.workflows.getManager((ActionClass.COMPUTE, ActionClass.COMPUTE,
                                                 ActionClass.TRANSFER, ActionClass.API)[index])
            with patch.object(manager, 'startOrResumeAction', side_effect=AssertionError('submitted')), \
                    patch.object(manager, 'queryRecordedStatus', side_effect=AssertionError('polled')):
                info = self.workflows.getActionSummary(action_id)
                wire, _ = registry.invoke(self.workflows, 'mcp', 'get_action_info', {'action_id': action_id})
                full = self.workflows.getActionDetails(action_id)
            self.assertIsInstance(info, ActionSummaryInfo)
            self.assertEqual(info.summary, action.getActionSummary())
            self.assertEqual(wire['result'], info.model_dump(mode='json'))
            self.assertFalse(wire['result']['detailed'])
            self.assertNotIn('definition', wire['result'])
            self.assertEqual(info.model_dump(exclude={'summary', 'detailed'}),
                             full.model_dump(exclude={'definition', 'detailed'}))
            self.assertIsNone(info.execution)
        self.assertEqual(info.summary.operation_count, 2)
        self.assertEqual(info.summary.operation_types, ['MakeDirectory', 'WriteFile'])
        self.assertNotIn('content', wire['result']['summary'])
        with self.workflows.conn as conn:
            self.assertEqual(conn.total_changes, changes)
        schema = next(item for item in registry.describe('mcp') if item.name == 'get_action_info')
        self.assertFalse(schema.input_schema['properties']['detailed']['default'])
        mapping = schema.output_schema['$defs']['ActionSummaryInfo']['properties']['summary']['discriminator']['mapping']
        self.assertEqual(set(mapping), {'compute', 'globus_transfer', 'api'})
        for invalid in ('true', 1, None):
            with self.assertRaises(ValidationError):
                registry.invoke(self.workflows, 'mcp', 'get_action_info', {'action_id': 1, 'detailed': invalid})

    def test_registered_custom_summary_schema_is_preserved(self):
        """A registered extension remains typed and advertises all fields through MCP.

        Discover the registry before adding a summary type, then override the
        action's curated output without changing persisted definitions or state.
        """
        self.workflows.enqueueWorkflow(self.compute)
        manager = self.workflows.getManager(ActionClass.COMPUTE)
        manager._recordSchedulingIntentIfNew(self.compute, 1, 1)
        registry = FunctionRegistry(self.workflows)
        with patch.dict(action_summaries._summary_schema.schemas), \
                patch.object(action_summaries._summary_schema, 'adapter', action_summaries._summary_schema.adapter):
            @registerActionSummarySchema
            class CustomSummary(ComputeSummary):
                """Compute summary with an additional curated provider annotation (str)."""

                summary_type: Literal['custom_summary'] = 'custom_summary'
                annotation: str

            summary = CustomSummary(**self.compute.getActionSummary().model_dump(exclude={'summary_type'}),
                                    annotation='curated extension')
            with patch.object(type(self.compute), 'getActionSummary', return_value=summary):
                info = self.workflows.getActionSummary(1)
                managed = manager.getActionSummary(1)
                wire, _ = registry.invoke(self.workflows, 'mcp', 'get_action_info', {'action_id': 1})
            self.assertIs(info.summary, summary)
            self.assertIs(managed.summary, summary)
            self.assertEqual(info.execution, managed.execution)
            self.assertEqual(wire['result']['summary']['annotation'], 'curated extension')
            restored = ActionInfoResult.model_validate_json(json.dumps(wire))
            self.assertIsInstance(restored.result.summary, CustomSummary)
            self.assertEqual(restored.result, info)
            schema = ActionInfoResult.model_json_schema(mode='serialization')
            self.assertIn('annotation', schema['$defs']['CustomSummary']['properties'])
            with self.assertRaisesRegex(ValueError, 'Duplicate'):
                registerActionSummarySchema(type('ConflictingSummary', (CustomSummary,), {}))

    def test_unregistered_summary_rejected_before_submission_and_export(self):
        """Reject an unregistered summary subclass at submission, model validation and export.

        Inheriting a registered discriminator does not register the subclass.
        Check that a rejected submission leaves no workflow records behind.
        """
        class UnregisteredSummary(ComputeSummary):
            """Unregistered concrete summary used to test exact-class validation."""

            annotation: str = 'extra field'

        summary = UnregisteredSummary(**self.compute.getActionSummary().model_dump())
        with patch.object(type(self.compute), 'getActionSummary', return_value=summary):
            with self.assertRaisesRegex(ValidationError, 'Unregistered action summary'):
                self.workflows.enqueueWorkflow(self.compute)
        self.assertEqual(self.workflows.listWorkflows(), [])
        self.workflows.enqueueWorkflow(self.compute)
        manager = self.workflows.getManager(ActionClass.COMPUTE)
        manager._recordSchedulingIntentIfNew(self.compute, 1, 1)
        info = manager.getActionSummary(1)
        with self.assertRaisesRegex(ValidationError, 'Unregistered action summary'):
            ManagedActionSummary(summary=summary, execution=info.execution)
        info.summary = summary
        with self.assertRaises(PydanticSerializationError):
            info.model_dump()

    def test_pending_definitions_and_binary_json(self):
        """Return every declared field before manager registration, encoding bytes as Base64 in tools.

        Queue all categories in one inactive chain. Provider methods are made
        unusable to prove that inspection neither submits nor polls. The native
        result retains bytes; the registered tool performs JSON serialization.
        """
        workflow_id = self.workflows.enqueueWorkflow(self.stages)
        registry = FunctionRegistry(self.workflows)
        for index, action in enumerate(self.stages):
            action_id = index + 1
            manager = self.workflows.getManager((ActionClass.COMPUTE, ActionClass.COMPUTE,
                                                 ActionClass.TRANSFER, ActionClass.API)[index])
            with patch.object(manager, 'startOrResumeAction', side_effect=AssertionError('submitted')), \
                    patch.object(manager, 'queryRecordedStatus', side_effect=AssertionError('polled')):
                info = self.workflows.getActionDetails(action_id).model_dump()
                wire, _ = registry.invoke(self.workflows, 'mcp', 'get_action_info', {'action_id': action_id, 'detailed': True})
            self.assertEqual(info['workflow_id'], workflow_id)
            self.assertEqual(info['workflow_stage'], index)
            self.assertEqual(info['action_status'], 'PENDING')
            self.assertIsNone(info['execution'])
            self.assertEqual(set(info['definition']), {entry.name for entry in fields(action)})
            self.assertEqual(wire['result']['action_type'], type(action).__name__)
            self.assertFalse(manager.hasAction(action_id))
        self.assertEqual(info['definition']['operations'][1]['content'], b'\x00\xff')
        self.assertEqual(wire['result']['definition']['operations'][1]['content'], {'base64': 'AP8='})
        json.dumps(wire, allow_nan=False)

    def test_execution_uses_manager_state_without_polling(self):
        """Prefer manager state over the copied workflow state and expose recorded diagnostics.

        Persist each execution status directly to isolate the read path from
        workers. Execution metadata must come from the typed snapshot without
        calling queryRecordedStatus or forcing any API poll.
        """
        self.workflows.enqueueWorkflow([self.compute])
        manager = self.workflows.getManager(ActionClass.COMPUTE)
        manager._recordSchedulingIntentIfNew(self.compute, 1, 1)
        for status in (ActionStatus.SCHEDULING, ActionStatus.ACTIVE, ActionStatus.PROVIDER_HELD, ActionStatus.COMPLETED,
                       ActionStatus.FAILED, ActionStatus.CANCELING, ActionStatus.CANCELED):
            with manager.conn as conn:
                conn.execute('UPDATE computes SET action_status = ?, api_status = ?, last_submission_error = ? WHERE action_id = 1',
                             (status.name, 'provider-state', 'server detail'))
            with patch.object(manager, 'queryRecordedStatus', side_effect=AssertionError('unexpected status query')):
                info = self.workflows.getActionDetails(1).model_dump()
                summary = self.workflows.getActionSummary(1)
            self.assertEqual(summary.action_status, status.name)
            self.assertEqual(summary.execution.model_dump(), info['execution'])
            self.assertEqual(info['action_status'], status.name)
            self.assertEqual(info['execution']['api_status'], 'provider-state')
            self.assertEqual(info['execution']['last_submission_error'], 'server detail')
            self.assertNotIn('executable', info['execution'])

    def test_schema_advertises_definitions_and_validates_ids(self):
        """Advertise all four definition variants and reject malformed or unknown action IDs."""
        registry = FunctionRegistry(self.workflows)
        description = next(item for item in registry.describe('mcp') if item.name == 'get_action_info')
        definitions = description.output_schema['$defs']
        mapping = definitions['ActionInfo']['properties']['definition']['discriminator']['mapping']
        self.assertEqual(set(mapping), {'execute_job', 'batch_script', 'globus_transfer', 'api'})
        # The native model advertises the complete same definition schema:
        # no generated subclass or instance conversion is involved.
        native = ActionInfo.model_json_schema(mode='serialization')
        self.assertEqual(native['properties']['definition'], definitions['ActionInfo']['properties']['definition'])
        execution = native['properties']['execution']['anyOf'][0]['discriminator']['mapping']
        self.assertEqual(set(execution), {'async', 'api'})
        self.assertNotIn('RegisteredActionInfo', definitions)
        self.assertIn('pre_launch', definitions['ExecuteJobComputeAction']['properties'])
        self.assertIn('script_body', definitions['ExecuteBatchScriptComputeAction']['properties'])
        for invalid in (0, -1, True, '1'):
            with self.assertRaises(ValidationError):
                registry.invoke(self.workflows, 'mcp', 'get_action_info', {'action_id': invalid, 'detailed': True})
        with self.assertRaises(FunctionError) as caught:
            registry.invoke(self.workflows, 'mcp', 'get_action_info', {'action_id': 999, 'detailed': True})
        self.assertEqual(caught.exception.code, 'action_not_found')

    def test_transfer_and_api_execution_details(self):
        """Read transfer provider state and an API sequence checkpoint from their owning managers.

        Record intents/checkpoints without workers so operations never execute;
        inspect each through tool dispatch to verify definition/state separation.
        """
        self.workflows.enqueueWorkflow(self.stages)
        transfers = self.workflows.getManager(ActionClass.TRANSFER)
        transfers._recordSchedulingIntentIfNew(self.stages[2], 1, 3)
        api = self.workflows.getManager(ActionClass.API)
        api._recordAction(self.stages[3], 1, 4, ActionStatus.SCHEDULING)
        # Registration checks must not revalidate or copy known instances when
        # constructing details, even though APIAction revalidates on submission.
        snapshot = api.getActionDetails(4)
        self.assertIs(ManagedActionDetails(definition=snapshot.definition,
                                         execution=snapshot.execution).definition, snapshot.definition)
        with api.conn as conn:
            conn.execute('UPDATE api_actions SET next_operation = 1, error = ? WHERE action_id = 4',
                         ('operation diagnostic',))
        registry = FunctionRegistry(self.workflows)
        transfer, _ = registry.invoke(self.workflows, 'mcp', 'get_action_info', {'action_id': 3, 'detailed': True})
        sequence, _ = registry.invoke(self.workflows, 'mcp', 'get_action_info', {'action_id': 4, 'detailed': True})
        self.assertEqual(transfer['result']['definition']['source_path_type'], 'filesystem')
        self.assertEqual(transfer['result']['execution']['submission_attempts'], 0)
        self.assertEqual(sequence['result']['execution']['next_operation'], 1)
        self.assertEqual(sequence['result']['execution']['error'], 'operation diagnostic')
        self.assertEqual(sequence['result']['definition']['operations'][1]['content'], {'base64': 'AP8='})

    def test_unregistered_custom_definition_is_rejected_before_persistence(self):
        """Reject unregistered actions at submission and in details models, including export.

        An invalid later stage must not persist a partial workflow. Direct
        manager submission and details construction use the same registration
        contract, rather than allowing a native-only type that MCP cannot show.
        """
        custom = CustomCompute(**{entry.name: getattr(self.compute, entry.name)
                                  for entry in fields(self.compute) if entry.name != 'type'})
        with self.assertRaisesRegex(ValueError, 'Unregistered action'):
            self.workflows.enqueueWorkflow([self.compute, custom])
        self.assertEqual(self.workflows.listWorkflows(), [])
        manager = self.workflows.getManager(ActionClass.COMPUTE)
        with self.assertRaisesRegex(ValueError, 'Unregistered action'):
            manager.startOrResumeAction(custom, workflow_id=1, action_id=1)
        self.assertFalse(manager.hasAction(1))

        self.workflows.enqueueWorkflow(self.compute)
        manager._recordSchedulingIntentIfNew(self.compute, 1, 1)
        details = manager.getActionDetails(1)
        with self.assertRaisesRegex(ValidationError, 'Unregistered action'):
            ManagedActionDetails(definition=custom, execution=details.execution)
        details.definition = custom
        with self.assertRaises(PydanticSerializationError):
            details.model_dump()

    def test_registered_custom_class_and_duplicate_tag(self):
        """Register a custom dataclass and include its added fields in schemas.

        Isolate registry mutations so this extension never changes other tests'
        advertised tools. Registration affects inspection, not workflow input.
        """
        with patch.dict(action_info._action_schema.schemas), \
                patch.object(action_info._action_schema, 'adapter', action_info._action_schema.adapter):
            registerActionSchema(CustomCompute)
            custom = CustomCompute(**{entry.name: getattr(self.compute, entry.name)
                                      for entry in fields(self.compute) if entry.name != 'type'})
            self.workflows.enqueueWorkflow(custom)
            registry = FunctionRegistry(self.workflows)
            wire, _ = registry.invoke(self.workflows, 'mcp', 'get_action_info', {'action_id': 1, 'detailed': True})
            self.assertEqual(wire['result']['definition']['note'], 'custom field')
            schema = ActionInfoResult.model_json_schema(mode='serialization')
            self.assertIn('CustomCompute', schema['$defs'])
            with self.assertRaisesRegex(ValueError, 'Duplicate'):
                registerActionSchema(type('ConflictingCompute', (CustomCompute,), {}))

    def test_registered_execution_model_preserves_custom_manager_fields(self):
        """Register a manager extension and expose its fields through existing models and MCP.

        Publish the tool registry first, then register an execution subclass to
        prove field schemas are resolved without rebuilding response models.
        Substitute only the manager's snapshot; workflow storage remains real.
        """
        self.workflows.enqueueWorkflow(self.compute)
        manager = self.workflows.getManager(ActionClass.COMPUTE)
        manager._recordSchedulingIntentIfNew(self.compute, 1, 1)
        original = manager.getActionDetails(1)
        registry = FunctionRegistry(self.workflows)
        with patch.dict(action_info._execution_schema.schemas), \
                patch.object(action_info._execution_schema, 'adapter', action_info._execution_schema.adapter):
            @registerActionExecutionSchema
            class CustomExecutionDetails(AsyncActionExecutionDetails):
                """Additional provider progress belonging to a custom execution manager."""

                execution_type: Literal['custom_execution'] = 'custom_execution'
                provider_stage: str

            execution = CustomExecutionDetails.model_validate(dict(original.execution.model_dump(),
                execution_type='custom_execution', provider_stage='stage-3'))
            snapshot = ManagedActionDetails(definition=original.definition, execution=execution)
            with patch.object(manager, 'getActionDetails', return_value=snapshot):
                info = self.workflows.getActionDetails(1)
                self.assertIs(info.execution, execution)
                self.assertIs(ActionInfoResult(result=info).result, info)
                wire, _ = registry.invoke(self.workflows, 'mcp', 'get_action_info', {'action_id': 1, 'detailed': True})
            self.assertEqual(wire['result']['execution']['provider_stage'], 'stage-3')
            self.assertEqual(wire['result']['execution']['execution_type'], 'custom_execution')
            restored = ActionInfo.model_validate_json(info.model_dump_json())
            self.assertIsInstance(restored.definition, ExecuteJobComputeAction)
            self.assertIsInstance(restored.execution, CustomExecutionDetails)
            self.assertEqual(restored.execution.provider_stage, 'stage-3')
            schema = ActionInfo.model_json_schema(mode='serialization')
            self.assertIn('provider_stage', schema['$defs']['CustomExecutionDetails']['properties'])
            managed_schema = ManagedActionDetails.model_json_schema(mode='serialization')
            self.assertIn('custom_execution', managed_schema['properties']['execution']['discriminator']['mapping'])
            # Nested Pydantic filters must still work through the field hook.
            filtered = info.model_dump(exclude={'execution': {'provider_stage'}})
            self.assertNotIn('provider_stage', filtered['execution'])

    def test_execution_registration_rejects_invalid_and_conflicting_schemas(self):
        """Reject wrong bases, missing discriminators and duplicate tags without registry changes."""
        with self.assertRaisesRegex(ValueError, 'derive from ActionExecutionDetails'):
            registerActionExecutionSchema(ExecuteJobComputeAction)

        class MissingTag(AsyncActionExecutionDetails):
            """A subclass that replaces its required literal tag with a general string."""

            execution_type: str = 'invalid'

        with self.assertRaisesRegex(ValueError, 'literal string execution_type'):
            registerActionExecutionSchema(MissingTag)

        class ConflictingTag(AsyncActionExecutionDetails):
            """A different concrete class claiming the existing async discriminator."""

        with self.assertRaisesRegex(ValueError, 'Duplicate execution schema type'):
            registerActionExecutionSchema(ConflictingTag)

    def test_unregistered_execution_model_is_rejected_by_details_models(self):
        """Reject unregistered execution subclasses even when they inherit a registered tag.

        Validate both manager and workflow containers. Also attempt export
        after bypassing construction through assignment, ensuring an unknown
        subclass cannot silently lose fields or reach the MCP response.
        """
        self.workflows.enqueueWorkflow(self.compute)
        manager = self.workflows.getManager(ActionClass.COMPUTE)
        manager._recordSchedulingIntentIfNew(self.compute, 1, 1)
        original = manager.getActionDetails(1)

        class UnregisteredExecution(AsyncActionExecutionDetails):
            """An unregistered extension whose fields must not be trimmed to its parent."""

            extra_progress: str = 'native detail'

        execution = UnregisteredExecution.model_validate(original.execution.model_dump())
        with self.assertRaisesRegex(ValidationError, 'Unregistered execution') as invalid:
            ManagedActionDetails(definition=original.definition, execution=execution)
        # A broken manager implementation must report a backend schema error,
        # rather than claiming that this existing action ID does not exist.
        with patch.object(manager, 'getActionDetails', side_effect=invalid.exception):
            with self.assertRaises(FunctionError) as caught:
                FunctionRegistry(self.workflows).invoke(self.workflows, 'mcp', 'get_action_info', {'action_id': 1, 'detailed': True})
        self.assertEqual(caught.exception.code, 'operation_failed')
        info = self.workflows.getActionDetails(1)
        with self.assertRaisesRegex(ValidationError, 'Unregistered execution'):
            ActionInfo(**dict(info.model_dump(exclude={'definition', 'execution'})),
                       definition=info.definition, execution=execution)
        original.execution = execution
        with self.assertRaises(PydanticSerializationError):
            original.model_dump()

    def test_pending_details_survive_reopening_database(self):
        """Read complete future-stage metadata after reopening storage without starting workers."""
        with tempfile.TemporaryDirectory() as directory:
            path = f'{directory}/workflows.sqlite'
            workflows = WorkflowData(path, max_workflows_active=0)
            try:
                workflows.enqueueWorkflow(self.stages)
                before = workflows.getActionDetails(4).model_dump()
            finally:
                workflows.conn.close()
            recovered = WorkflowData(path, max_workflows_active=0)
            try:
                self.assertEqual(recovered.getActionDetails(4).model_dump(), before)
                self.assertFalse(recovered.getManager(ActionClass.API).hasAction(4))
            finally:
                recovered.conn.close()


if __name__ == '__main__':
    unittest.main()
