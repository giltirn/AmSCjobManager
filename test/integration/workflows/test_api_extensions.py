"""Python extension operations preserve JSON behavior and durable checkpoints."""

from dataclasses import field
import json
import os
from pathlib import Path
import tempfile
from threading import Event, get_ident
import time
import unittest
from unittest.mock import patch
from typing import Literal

from pydantic import ConfigDict, PydanticInvalidForJsonSchema, ValidationError
from pydantic_core import PydanticSerializationError
from pydantic.dataclasses import dataclass as validated_dataclass

from amscjobmanager.actions_base import ActionClass
from amscjobmanager.action_manager import ActionStatus, SimulatedCrash
from amscjobmanager.api_actions import APIAction, APIActionStageBase, WriteFile, registerAPIOperation
from amscjobmanager.workflow_data import WorkflowData
from amscjobmanager.workflow import workflow_adapter
from amscjobmanager.server.functions import FunctionRegistry
from support.action_manager_helpers import startWorkflows
from support.action_manager_helpers import advanceWorkers
from support.action_manager_helpers import DirectAPIActions

OBSERVED = []


@registerAPIOperation
class RecordOperation(APIActionStageBase):
    """Persist text and observe process state using importable, pickleable fields."""

    path: str
    text: str
    fail: bool = False

    def execute(self, workflow_id):
        """Record workflow_id/process/thread in shared state and write captured text."""
        OBSERVED.append((workflow_id, os.getpid(), get_ident()))
        if self.fail:
            raise RuntimeError('extension failure')
        Path(self.path).write_text(self.text)


@registerAPIOperation
@validated_dataclass
class ValidatedOperation(APIActionStageBase):
    """An application dataclass with Pydantic validation and JSON serialization."""

    message: str
    type: Literal['validated_operation'] = field(default='validated_operation', kw_only=True)

    def execute(self, workflow_id):
        """Accept workflow_id without producing external effects."""


@validated_dataclass
class UnregisteredOperation(APIActionStageBase):
    """A valid Pydantic class deliberately absent from the operation registry."""

    type: Literal['unregistered_operation'] = 'unregistered_operation'

    def execute(self, workflow_id: int) -> None:
        """Fail if invoked; workflow_id (int) is unused because validation must prevent execution."""
        raise AssertionError('An unregistered operation executed')


class APIExtensionTests(unittest.TestCase):
    def test_submission_persists_the_manager_validated_instance(self):
        """Persist a manager's validated replacement without modifying the caller's action.

        Substitute a manager validator that normalizes a custom operation's
        input. WorkflowData must delegate and store its returned instance,
        rather than storing the original or imposing its own validation rules.
        """
        original = APIAction([ValidatedOperation('original')])
        validated = APIAction([ValidatedOperation('normalized')])
        workflows = WorkflowData(_test_auto_start=False)
        try:
            manager = workflows.getManager(ActionClass.API)
            with patch.object(manager, 'validateAction', return_value=validated) as validate:
                workflows.enqueueWorkflow(original)
            validate.assert_called_once_with(original)
            self.assertEqual(workflows.getActionDetails(1).definition.operations[0].message, 'normalized')
            self.assertEqual(original.operations[0].message, 'original')
        finally:
            workflows.conn.close()

    def test_unregistered_operations_rejected_before_persistence(self):
        """Reject unregistered instances, JSON tags and mutated lists before any workflow is stored.

        Pydantic validates construction and assignment. Workflow submission asks
        the owning manager to validate current lists before any INSERT, including
        a bad later stage. Direct manager submissions enforce the same contract.
        Inspection merely returns the existing dataclass without validation.
        """
        operation = UnregisteredOperation()

        @validated_dataclass
        class UnregisteredWriteFile(WriteFile):
            """An unregistered subclass sharing a built-in tag but declaring an extra field."""

            extra_data: str = 'must not disappear'

        for value in (operation, {'type': 'unregistered_operation'},
                      UnregisteredWriteFile('local', '/tmp/unused', 'data')):
            with self.assertRaises(ValidationError):
                APIAction([value])
        action = APIAction()
        with self.assertRaises(ValidationError):
            action.operations = [operation]
        action.operations.append(operation)
        self.assertIs(action.getActionDetails(), action)
        # The shared registry must also reject mutated unregistered values on
        # export, rather than silently serializing them as a registered parent.
        with self.assertRaises(PydanticSerializationError):
            workflow_adapter.dump_json([action])
        workflows = WorkflowData(_test_auto_start=False)
        try:
            manager = workflows.getManager(ActionClass.API)
            statements = []
            with workflows.conn as conn:
                conn.set_trace_callback(statements.append)
            try:
                with patch.object(manager, 'validateAction', wraps=manager.validateAction) as validate:
                    with self.assertRaises(ValidationError):
                        workflows.enqueueWorkflow([APIAction(), action])
                    self.assertEqual(validate.call_count, 2)
                self.assertFalse(any(statement.lstrip().upper().startswith('INSERT') for statement in statements))
            finally:
                with workflows.conn as conn:
                    conn.set_trace_callback(None)
            self.assertEqual(workflows.listWorkflows(), [])
            with self.assertRaises(ValidationError):
                manager.validateAction(action)
            self.assertFalse(manager.hasAction(1))
        finally:
            workflows.conn.close()

    def test_registered_operations_have_complete_mcp_details_and_schema(self):
        """Use existing adapters and tool discovery to inspect a registered custom operation.

        Custom classes are registered after workflow_adapter was created. Their
        fields must still appear in its schema and the JSON returned by tools;
        no operation executes and curated summaries stay separate.
        """
        workflows = WorkflowData(_test_auto_start=False)
        try:
            action = APIAction([ValidatedOperation('full custom contents')])
            workflows.enqueueWorkflow(action)
            manager = workflows.getManager(ActionClass.API)
            # Read-only details must not invoke submission-time validation.
            with patch.object(manager, 'validateAction', side_effect=AssertionError('Inspection validated')):
                details = workflows.getActionDetails(1)
            self.assertIsInstance(details.definition, APIAction)
            self.assertIsInstance(details.definition.operations[0], ValidatedOperation)
            self.assertEqual(details.definition.getActionSummary().model_dump(), {
                'summary_type': 'api',
                'operation_count': 1, 'operation_types': ['ValidatedOperation']})
            registry = FunctionRegistry(workflows)
            result, _ = registry.invoke(workflows, 'mcp', 'get_action_info', {'action_id': 1, 'detailed': True})
            self.assertEqual(result['result']['definition']['operations'][0], {
                'message': 'full custom contents', 'type': 'validated_operation'})
            self.assertNotIn('operation_count', result['result']['definition'])
            schema = next(item for item in registry.describe('mcp') if item.name == 'get_action_info').output_schema
            self.assertIn('message', schema['$defs']['ValidatedOperation']['properties'])
            self.assertIn('next_operation', schema['$defs']['APIActionExecutionDetails']['properties'])
        finally:
            workflows.conn.close()

    def test_registration_rejects_duplicate_and_invalid_classes(self):
        """Reject invalid, conflicting and non-JSON schemas without replacing registered operations."""
        with self.assertRaisesRegex(ValueError, 'derive from APIActionStageBase'):
            registerAPIOperation(object)
        with self.assertRaisesRegex(ValueError, 'Duplicate API operation'):
            @validated_dataclass
            class DuplicateOperation(UnregisteredOperation):
                """A different class claiming the already-registered validation fixture's tag."""

                type: Literal['validated_operation'] = 'validated_operation'

            registerAPIOperation(DuplicateOperation)

        # A failed schema build must leave the previous registered union intact.
        @validated_dataclass(config=ConfigDict(arbitrary_types_allowed=True))
        class RuntimeOnlyOperation(APIActionStageBase):
            """An operation with a Python-only field that cannot be advertised as JSON Schema."""

            event: Event
            type: Literal['runtime_only_operation'] = field(default='runtime_only_operation', kw_only=True)

            def execute(self, workflow_id: int) -> None:
                """Take workflow_id (int), return None without work; registration must reject this schema."""

        with self.assertRaises(PydanticInvalidForJsonSchema):
            registerAPIOperation(RuntimeOnlyOperation)
        with self.assertRaises(ValidationError):
            APIAction([{'type': 'runtime_only_operation'}])
        self.assertIsInstance(APIAction([{'type': 'validated_operation', 'message': 'still valid'}]).operations[0],
                              ValidatedOperation)

    def test_python_instances_and_builtin_json_schema(self):
        """Round-trip inferred tags, explicit tags, and built-in operations through Python and JSON."""
        operation = ValidatedOperation('captured')
        inferred_operation = RecordOperation('/tmp/example', 'registered with an inferred tag')
        self.assertEqual(inferred_operation.type, 'record_operation')
        action = APIAction([operation, WriteFile('local', '/tmp/example', b'\xff'), inferred_operation])
        self.assertIs(action.operations[0], operation)
        self.assertIs(workflow_adapter.validate_python([action])[0].operations[0], operation)
        encoded = json.loads(workflow_adapter.dump_json([action]))
        self.assertEqual(encoded[0]['operations'][0], {'message': 'captured', 'type': 'validated_operation'})
        self.assertEqual(encoded[0]['operations'][1]['content'], {'base64': '/w=='})
        self.assertEqual(encoded[0]['operations'][2]['type'], 'record_operation')
        # Nested filters reach the concrete operation's serializer through the
        # same shared registry hook used by action/execution inspection.
        filtered = workflow_adapter.dump_python([action], exclude={0: {'operations': {0: {'message'}}}})
        self.assertEqual(filtered[0]['operations'][0], {'type': 'validated_operation'})
        builtin = APIAction([{'type': 'write_file', 'machine': 'local', 'path': '/tmp/example', 'content': 'x'}])
        self.assertIsInstance(builtin.operations[0], WriteFile)
        for mode in ('validation', 'serialization'):
            schema = workflow_adapter.json_schema(mode=mode)
            mapping = schema['$defs']['APIAction']['properties']['operations']['items']['discriminator']['mapping']
            self.assertEqual(set(mapping), {'make_directory', 'write_file', 'upload_file', 'download_file', 'copy_file', 'run_local',
                                           'record_operation', 'validated_operation'})
        restored = workflow_adapter.validate_json(workflow_adapter.dump_json([action]))
        self.assertIsInstance(restored[0].operations[0], ValidatedOperation)
        self.assertEqual(restored[0].operations[2], inferred_operation)
        for value in (object(), lambda workflow_id: None):
            with self.assertRaises(ValidationError):
                APIAction([value])
        with self.assertRaises(ValidationError):
            workflow_adapter.validate_json('[{"type":"api","operations":[{"type":"application_operation"}]}]')
        with self.assertRaises(TypeError):
            APIActionStageBase()

    def test_custom_operations_run_on_worker_in_same_process(self):
        """Real workers see module globals in this process, on a different thread."""
        with tempfile.TemporaryDirectory() as root:
            workflows = WorkflowData(Path(root) / 'workflows.sqlite')
            try:
                workflow_id = workflows.enqueueWorkflow(APIAction([RecordOperation(str(Path(root) / 'result'), 'saved')]))
                advanceWorkers(workflows)
                startWorkflows(workflows, [workflow_id])
                deadline = time.monotonic() + 5
                while workflows.headActionStatus(workflow_id) != ActionStatus.COMPLETED and time.monotonic() < deadline:
                    advanceWorkers(workflows)
                    workflows.progress()
                    time.sleep(.01)
                self.assertEqual(workflows.headActionStatus(workflow_id), ActionStatus.COMPLETED)
                self.assertEqual(OBSERVED[-1][:2], (workflow_id, os.getpid()))
                self.assertNotEqual(OBSERVED[-1][2], get_ident())
            finally:
                workflows.stopWorkers()
                workflows.conn.close()

    def test_recovery_replays_only_uncheckpointed_operation(self):
        """Reopen SQLite after effects/checkpoints and inspect replayed file effects."""
        for point in ('api_operation_0_checkpoint_persisted', 'api_operation_1_completed'):
            with self.subTest(point=point), tempfile.TemporaryDirectory() as root:
                first, second = Path(root) / 'first', Path(root) / 'second'
                database = Path(root) / 'workflows.sqlite'
                factories = {ActionClass.API: DirectAPIActions}
                workflows = WorkflowData(database, _test_crash_at=point, _test_action_manager_factories=factories)
                operation = RecordOperation(str(second), 'captured')
                workflow_id = workflows.enqueueWorkflow(APIAction([WriteFile('local', str(first), 'first'), operation]))
                # Mutating the caller after enqueue must not change persisted inputs.
                operation.text = 'changed after submission'
                with self.assertRaises(SimulatedCrash):
                    advanceWorkers(workflows)
                    startWorkflows(workflows, [workflow_id])
                workflows.conn.close()
                first.write_text('checkpoint preserved')
                second.write_text('partial')
                recovered = WorkflowData(database, _test_action_manager_factories=factories)
                try:
                    advanceWorkers(recovered)
                    recovered._syncWorkflowStatuses()
                    self.assertEqual(first.read_text(), 'checkpoint preserved')
                    self.assertEqual(second.read_text(), 'captured')
                    self.assertEqual(recovered.headActionStatus(workflow_id), ActionStatus.COMPLETED)
                finally:
                    recovered.conn.close()

    def test_dependencies_and_custom_failure(self):
        """An extension waits for all keys, then records its ordinary exception."""
        with tempfile.TemporaryDirectory() as root:
            workflows = WorkflowData(Path(root) / 'workflows.sqlite', _test_action_manager_factories={ActionClass.API: DirectAPIActions})
            try:
                first = workflows.enqueueWorkflow(APIAction(producer_key='run/first'))
                second = workflows.enqueueWorkflow(APIAction(producer_key='run/second'))
                output = str(Path(root) / 'never')
                consumer = workflows.enqueueWorkflow(APIAction([RecordOperation(output, '', fail=True)],
                                                     depends_on=['run/first', 'AND', 'run/second']))
                advanceWorkers(workflows)
                startWorkflows(workflows, [consumer, first])
                advanceWorkers(workflows)
                workflows.progress()
                self.assertEqual(workflows.workflowStatus(consumer), ActionStatus.PENDING)
                advanceWorkers(workflows)
                startWorkflows(workflows, [second])
                advanceWorkers(workflows)
                workflows.progress()
                advanceWorkers(workflows)
                startWorkflows(workflows, [consumer])
                advanceWorkers(workflows)
                workflows.progress()
                self.assertEqual(workflows.workflowStatus(consumer), ActionStatus.FAILED)
                self.assertFalse(Path(output).exists())
            finally:
                workflows.conn.close()
