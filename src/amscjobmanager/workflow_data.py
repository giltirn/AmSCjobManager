from pathlib import Path
import sqlite3
from pydantic import BaseModel, Field, StrictBool, ValidationError
from .workflow import CancellationReason
from .actions_base import ActionDefinition, ActionClass, actionClass, evaluateDependencies
from .globus_transfer_action import GlobusDataTransfers
from .compute_action_manager import ComputeActions
from .api_action_manager import APIActions
from .database import LockedConnection
from .action_manager import ActionManager, ActionStatus, ActionStatusGroup, SimulatedCrash, initializeActionStatusViews, _ser, _unser
from .logging import wfmanLog
from .globals import addSandboxDirs, getSandboxDirs, removeSandboxDirs
from .manager_functions import EmptyFunctionResult, FunctionArguments, FunctionDefinition, FunctionError
from .action_info import ActionInfo, ActionSummaryInfo
from .manager_models import (
    ListWorkflowArguments, MachineFilter, SandboxArguments, SandboxDirectoryListing,
    SubmitWorkflowArguments, WorkflowIdArguments, WorkflowListing, WorkflowReceipt, WorkflowSummary,
    RestartWorkflowArguments, WorkflowActionListing,
    WorkflowDependencyFilter, WorkflowDependencyListing, WorkflowDependencySummary,
)
import time
import json
from typing import Annotated, Tuple


class ActionIdArguments(FunctionArguments):
    """Select action_id (positive strict int), a global database ID rather than a stage index."""

    action_id: int = Field(gt=0, strict=True, description='Global action database ID, not a workflow ID or stage index.')


class ActionInfoArguments(ActionIdArguments):
    """Select action_id (positive strict int); detailed (strict bool) defaults False.

    False returns curated summary fields; True returns the complete definition.
    Both forms include recorded identity and execution metadata without polling.
    """

    detailed: StrictBool = Field(default=False, description='Return the complete definition, including scripts and arguments, instead of the curated summary.')


class ActionInfoResult(BaseModel):
    """result (ActionSummaryInfo | ActionInfo) wraps one recorded action for the MCP/CLI response envelope."""

    result: Annotated[ActionSummaryInfo | ActionInfo, Field(discriminator='detailed')] = Field(description='Recorded summary by default, or complete definition when detailed is true.')


class WorkflowData:
    """Submit, track and progress workflows backed by a database.

    Own workflow/sandbox function definitions alongside the domain operations;
    callers or transport dispatchers supply any required WorkflowManager lock.
    Use one live WorkflowData instance per database. Its connection lock serializes
    threads sharing this instance; separate instances/processes are not
    coordinated. Close the previous instance before reopening for recovery.
    """

    def __init__(self, filename: str | None = None, max_workflows_active=10,
                 *, _test_crash_at: str | None = None,
                 _test_action_manager_factories=None, poll_freq=30):
        """Initialize workflow storage and recover unfinished action workers.

        filename (str | None) is the SQLite path, or None for memory-only storage.
        max_workflows_active (int, default 10) caps automatic starts; zero disables
        automatic starts. poll_freq (float, default 30) is remote-action supervisor
        delay in seconds; API sequences have no polling interval. _test_crash_at (str | None) selects a test crash boundary;
        _test_action_manager_factories (dict[ActionClass, callable] | None) overrides
        manager constructors for tests. Return None after restoring supervision
        of unfinished stored actions; pending workflows are not started.
        """
        if filename is not None and "~" in str(filename):
            raise ValueError("Database paths containing '~' are not supported")
        db_path = ":memory:" if filename is None else str(Path(filename))
        self.max_workflows_active = max_workflows_active
        connection = sqlite3.connect(db_path, check_same_thread=False)
        connection.row_factory = sqlite3.Row
        connection.execute('PRAGMA foreign_keys = ON')
        self.conn = LockedConnection(connection)
        initializeActionStatusViews(self.conn)
        
        self._test_crash_at = _test_crash_at
        manager_factories = {
            ActionClass.TRANSFER: GlobusDataTransfers,
            ActionClass.COMPUTE: ComputeActions,
            ActionClass.API: APIActions,
        }
        if _test_action_manager_factories:
            manager_factories.update(_test_action_manager_factories)
        self.action_man: dict[ActionClass, ActionManager] = {
            action_class: factory(self.conn, _test_crash_at=self._test_crash_at,
                                  **({} if action_class == ActionClass.API else {"poll_freq": poll_freq}))
            for action_class, factory in manager_factories.items()
        }

        with self.conn as conn:
            # Workflow records identify the sequential head and retain durable
            # overall workflow status independently of action history.
            conn.execute("""
                CREATE TABLE IF NOT EXISTS workflows (
                    workflow_id INTEGER PRIMARY KEY,
                    workflow_group TEXT,
                    submission_key TEXT UNIQUE,
                    workflow_stage INTEGER NOT NULL,
                    workflow_status TEXT NOT NULL CHECK (workflow_status IN (
                        'PENDING', 'ACTIVE', 'COMPLETED', 'FAILED', 'CANCELING', 'CANCELED')),
                    cancellation_reason TEXT CHECK (cancellation_reason IN ('User', 'UnsatisfiableDependency')),
                    last_status_change INTEGER NOT NULL
                )
            """)
            conn.execute("""
                CREATE TABLE IF NOT EXISTS actions (
                    action_id INTEGER PRIMARY KEY,
                    workflow_id INTEGER NOT NULL REFERENCES workflows(workflow_id),
                    workflow_stage INTEGER NOT NULL CHECK (workflow_stage >= 0),
                    action_class TEXT NOT NULL,
                    action_type TEXT NOT NULL,
                    action_status TEXT NOT NULL,
                    depends_on TEXT,
                    producer_key TEXT,
                    details BLOB NOT NULL,
                    last_status_change INTEGER NOT NULL,
                    UNIQUE (workflow_id, workflow_stage)
                )
            """)
            conn.execute('CREATE INDEX IF NOT EXISTS actions_by_producer_key ON actions(producer_key)')
            conn.execute('CREATE INDEX IF NOT EXISTS workflows_by_workflow_status ON workflows(workflow_status)')

            # This read-only projection keeps all head lookups consistent without
            # duplicating action metadata or execution status in the workflows table.
            # Stage -1 retains the public convention for a workflow not yet started.
            conn.execute("""
                CREATE VIEW IF NOT EXISTS workflow_heads AS
                SELECT j.workflow_id, j.workflow_group, j.submission_key, j.workflow_stage,
                       j.workflow_status, j.cancellation_reason,
                       MAX(j.last_status_change, COALESCE(a.last_status_change, 0)) AS last_status_change,
                       a.action_id AS head_action_id,
                       COALESCE(a.action_class, 'NONE') AS head_action_class,
                       COALESCE(a.action_type, 'NoneType') AS head_action_type,
                       COALESCE(a.action_status, 'COMPLETED') AS head_action_status,
                       a.details AS action_details
                FROM workflows j LEFT JOIN actions a ON a.workflow_id = j.workflow_id
                    AND a.workflow_stage = CASE WHEN j.workflow_stage = -1 THEN 0 ELSE j.workflow_stage END
            """)

        # Only current unfinished heads recover execution workers. Queued action
        # records already have permanent IDs, but must not start during recovery.
        try:
            self.resumeActions()
        except BaseException:
            self.stopWorkers()
            self.conn.close()
            raise

    def getMCPFunctions(self) -> tuple[FunctionDefinition, ...]:
        """Describe workflow and sandbox inspection operations independently of transport.

        Take no arguments; return definitions with local annotated callables.
        Callables receive the current WorkflowData instance and validated input, returning
        output models. The caller supplies any required WorkflowManager lock;
        discovery does not execute operations.
        """
        def _get_action_info(workflows: WorkflowData, args: ActionInfoArguments) -> ActionInfoResult:
            """Inspect args.action_id (global int) through workflows (WorkflowData).

            Return ActionInfoResult containing a summary by default or full details
            when args.detailed is True, without provider polls.
            The caller supplies the workflow-manager lock. Unknown IDs produce
            public errors; details models enforce registered schemas.
            """
            try:
                info = (workflows.getActionDetails(args.action_id) if args.detailed
                        else workflows.getActionSummary(args.action_id))
            except ValidationError:
                # Invalid manager details are backend schema errors, not missing IDs.
                raise
            except ValueError as exc:
                raise FunctionError('action_not_found', str(exc)) from exc
            return ActionInfoResult(result=info)

        def _retry_action_worker(workflows: WorkflowData, args: ActionIdArguments) -> ActionInfoResult:
            """Resume worker recovery for args.action_id through the owning action manager.

            workflows is the locked WorkflowData instance; args supplies a
            positive global action database ID. Return ActionInfoResult with
            its recorded summary/execution metadata. Do not reset action
            definitions, provider identity, operation cursor or wallet accounting.
            Invalid retries produce worker_recovery_retry_rejected.
            """
            try:
                info = workflows.getActionDetails(args.action_id)
                workflows.getManager(ActionClass[info.action_class]).retryActionWorker(args.action_id)
            except ValidationError:
                raise
            except (ValueError, RuntimeError) as exc:
                raise FunctionError('worker_recovery_retry_rejected', str(exc)) from exc
            return ActionInfoResult(result=workflows.getActionSummary(args.action_id))

        def _list_workflow_actions(workflows: WorkflowData, args: WorkflowIdArguments) -> WorkflowActionListing:
            """List actions for args.workflow_id using workflows (WorkflowData).

            args (WorkflowIdArguments) supplies a positive workflow database ID.
            Return WorkflowActionListing with ordered action IDs and recorded status
            names. Unknown workflows produce workflow_not_found. The caller owns
            any required WorkflowManager lock; no remote polling occurs.
            """
            try:
                actions = workflows.listWorkflowActions(args.workflow_id)
            except ValueError as exc:
                raise FunctionError('workflow_not_found', str(exc)) from exc
            return WorkflowActionListing(result=[
                dict(action_id=action['action_id'], action_status=action['action_status'].name)
                for action in actions
            ])

        def _submit_workflow(workflows: WorkflowData, args: SubmitWorkflowArguments) -> WorkflowReceipt:
            """Submit args (SubmitWorkflowArguments) through workflows (WorkflowData).

            Return WorkflowReceipt with the durable workflow ID and recorded status.
            The caller owns any required manager lock.
            """
            workflow_id = workflows.enqueueWorkflow(args.stages, args.workflow_group, submission_key=args.submission_key)
            return WorkflowReceipt(workflow_id=workflow_id, workflow_status=workflows.workflowStatus(workflow_id).name)

        def _restart_workflow(workflows: WorkflowData, args: RestartWorkflowArguments) -> WorkflowReceipt:
            """Restart args.workflow_id with args.replacements through workflows.

            workflows is the locked WorkflowData instance; args is validated
            RestartWorkflowArguments. Return WorkflowReceipt with its durable
            PENDING state. Invalid restarts produce workflow_restart_rejected;
            no provider calls or synchronous submissions occur.
            """
            try:
                workflows.restartWorkflow(args.workflow_id, args.replacements)
            except SimulatedCrash:
                raise
            except (ValueError, TypeError, RuntimeError) as exc:
                raise FunctionError('workflow_restart_rejected', str(exc)) from exc
            return WorkflowReceipt(workflow_id=args.workflow_id, workflow_status=workflows.workflowStatus(args.workflow_id).name)

        def _cancel_workflow(workflows: WorkflowData, args: WorkflowIdArguments) -> WorkflowReceipt:
            """Request cancellation using workflows (WorkflowData) and args (WorkflowIdArguments).

            Return WorkflowReceipt with args.workflow_id and its recorded status.
            The caller owns any required manager lock.
            """
            try:
                workflows.cancelWorkflow(args.workflow_id)
            except ValueError as exc:
                raise FunctionError('workflow_not_found', str(exc)) from exc
            return WorkflowReceipt(workflow_id=args.workflow_id, workflow_status=workflows.workflowStatus(args.workflow_id).name)

        def _list_workflows(workflows: WorkflowData, args: ListWorkflowArguments) -> WorkflowListing:
            """Read workflow/head summaries from workflows (WorkflowData).

            args (ListWorkflowArguments) selects filters and optional poll wakeup.
            Return WorkflowListing; the caller owns any required manager lock.
            """
            statuses = None if args.statuses is None else [ActionStatus[status] for status in args.statuses]

            # Validate an explicit ID even if filters exclude it, and apply
            # filtering again after a requested asynchronous status refresh.
            try:
                states = workflows.listWorkflows(args.workflow_id, statuses, cancellation_reason=args.cancellation_reason)
                if args.refresh:
                    workflows.progressActiveActions(force_poll=True)
                    states = workflows.listWorkflows(args.workflow_id, statuses, cancellation_reason=args.cancellation_reason)
            except ValueError as exc:
                raise FunctionError('workflow_not_found', str(exc)) from exc

            # Convert recorded domain state to the public response schema.
            summaries = []
            for state in states:
                workflow_id = state['workflow_id']
                head_status, api_status = workflows.headActionStatus(workflow_id, return_api_status=True)
                summaries.append(WorkflowSummary(
                    workflow_id=workflow_id, workflow_group=state['workflow_group'],
                    workflow_status=workflows.workflowStatus(workflow_id).name, workflow_stage=state['workflow_stage'],
                    cancellation_reason=state['cancellation_reason'],
                    head_action_id=state['head_action_id'], head_action_type=state['head_action_type'],
                    head_action_class=state['head_action_class'].name, head_action_status=head_status.name,
                    api_status=api_status, last_status_change=state['last_status_change'],
                ))
            return WorkflowListing(result=summaries)

        def _list_sandboxes(workflows: WorkflowData, args: MachineFilter) -> SandboxDirectoryListing:
            """Read registered sandbox roots using args (MachineFilter).

            workflows (WorkflowData) supplies the owner context but is unused.
            Return SandboxDirectoryListing without directory probes or authentication.
            """
            return SandboxDirectoryListing(result=getSandboxDirs(args.machine))

        def _list_dependency_groups(workflows: WorkflowData, args: WorkflowDependencyFilter) -> WorkflowDependencyListing:
            """Read connected groups from workflows (WorkflowData) selected by args (WorkflowDependencyFilter).

            Return WorkflowDependencyListing with status names serialized as strings.
            The caller owns any required manager lock; no provider polling occurs.
            """
            try:
                groups = workflows.listWorkflowDependencyGroups(args.workflow_id)
            except ValueError as exc:
                raise FunctionError('workflow_not_found', str(exc)) from exc
            return WorkflowDependencyListing(result=[[
                WorkflowDependencySummary(
                    workflow_id=workflow['workflow_id'], producer_keys=workflow['producer_keys'],
                    dependency_conditions=workflow['dependency_conditions'],
                    workflow_status=workflow['workflow_status'].name,
                ) for workflow in group
            ] for group in groups])

        return (
            FunctionDefinition('retry_action_worker', 'Resume automatic recovery of an unfinished action after worker errors or recovery suspension. Retain provider identity and operation progress; this does not restart the workflow.', _retry_action_worker),
            FunctionDefinition('get_action_info', 'Read a curated action summary and recorded execution details by global action_id, including pending stages. Set detailed=true for the complete definition, including scripts and arguments. Does not poll providers.', _get_action_info, read_only=True, idempotent=True),
            FunctionDefinition('submit_workflow', 'Persist an ordered workflow for background execution, or retrieve a keyed submission.', _submit_workflow),
            FunctionDefinition('restart_workflow', 'Restart a FAILED or CANCELED workflow with optional unfinished-action replacements. Preserve completed history and dependency metadata; revive viable dependency-canceled consumers. API actions replay from the beginning. Does not undo previous effects.', _restart_workflow),
            FunctionDefinition('cancel_workflow', 'Request workflow cancellation, including its current compute or transfer job.', _cancel_workflow, idempotent=True),
            FunctionDefinition('list_workflow_actions', 'List all action IDs and recorded statuses in one workflow, ordered by stage, including pending and historical actions. Does not poll providers.', _list_workflow_actions, read_only=True, idempotent=True),
            FunctionDefinition('list_workflows', 'List all workflows, or select one by its positive workflow_id.', _list_workflows, read_only=True, idempotent=True),
            FunctionDefinition('list_workflow_dependency_groups', 'List connected workflow dependency groups, or the full group containing one workflow_id. Includes all declared AND/OR alternatives, future stages and historical workflows; reads recorded state without polling.', _list_dependency_groups, read_only=True, idempotent=True),
            FunctionDefinition('list_sandbox_directories', 'List registered sandbox directories for all machines or one selected machine.', _list_sandboxes, read_only=True, idempotent=True),
        )

    def listWorkflowActions(self, workflow_id: int) -> list[dict]:
        """List every action in a workflow with its latest recorded execution status.

        workflow_id (positive int) is a workflow database ID. Return list[dict]
        in workflow-stage order, each with action_id (positive global action ID,
        int) and action_status (ActionStatus enum). List positions are zero-based
        workflow stages, not IDs. Include pending and historical stages; prefer
        manager status when a manager record exists, otherwise use queued status.
        Unknown workflows raise ValueError. Does not change records, start workers
        or poll providers; callers supply any running WorkflowManager lock.
        """
        with self.conn as conn:
            # Validate the workflow even when it has no action records.
            if conn.execute('SELECT 1 FROM workflows WHERE workflow_id = ?', (workflow_id,)).fetchone() is None:
                raise ValueError(f'Workflow {workflow_id} does not exist')
            rows = conn.execute(
                'SELECT action_id, action_class, action_status FROM actions '
                'WHERE workflow_id = ? ORDER BY workflow_stage', (workflow_id,)).fetchall()

            # Workers update manager records between workflow progression passes.
            # Read through each manager to avoid reporting a stale copied status.
            actions = []
            for row in rows:
                manager = self.getManager(ActionClass[row['action_class']])
                status = ActionStatus[row['action_status']]
                if manager.hasAction(row['action_id']):
                    status, _ = manager.queryRecordedStatus(row['action_id'])
                actions.append(dict(action_id=row['action_id'], action_status=status))
            return actions

    def getActionSummary(self, action_id: int) -> ActionSummaryInfo:
        """Read curated action fields alongside recorded workflow and execution metadata.

        action_id (positive int) is a global database ID, not a workflow ID or
        stage index. Return ActionSummaryInfo with a registered summary model,
        identity/status/stage fields, and optional execution model (None before
        manager registration). Unknown IDs raise ValueError. Reads do not poll
        or start work; callers supply any running WorkflowManager lock.
        """
        details = self.getActionDetails(action_id)
        return ActionSummaryInfo(
            **details.model_dump(exclude={'definition', 'execution', 'detailed'}),
            summary=details.definition.getActionSummary(), execution=details.execution)

    def getActionDetails(self, action_id: int) -> ActionInfo:
        """Read a complete action definition and recorded state as a Pydantic model.

        action_id (positive int) is the global action database ID, not a workflow
        ID or list position. Return ActionInfo: action_id/workflow_id (int),
        workflow_stage (zero-based int), action_class/action_type (str),
        action_status (ActionStatus name), definition (concrete Pydantic action
        dataclass), detailed (always True), and execution (manager-owned Pydantic model, or None before
        registration). Stored paths remain unexpanded. Manager status takes
        precedence over the workflow's copied status. Unknown IDs raise
        ValueError. Do not poll or change records; callers supply any running
        WorkflowManager lock. Returned models are detached from stored state.
        """
        with self.conn as conn:
            # All queued stages have definitions, even before an execution
            # manager has created its own record for the action.
            row = conn.execute('SELECT * FROM actions WHERE action_id = ?', (action_id,)).fetchone()
            if row is None:
                raise ValueError(f'Unknown action_id: {action_id}')
            action = _unser(row['details']).getActionDetails()

            # Managers own execution state and return typed snapshots through
            # their public interface. Inspection never initiates remote polling.
            manager = self.getManager(ActionClass[row['action_class']])
            execution = None
            status = row['action_status']
            if manager.hasAction(action_id):
                execution = manager.getActionDetails(action_id).execution
                status = execution.action_status
            return ActionInfo(action_id=row['action_id'], workflow_id=row['workflow_id'],
                              workflow_stage=row['workflow_stage'], action_class=row['action_class'],
                              action_type=row['action_type'], action_status=status,
                              definition=action, execution=execution)

    def getAdminFunctions(self) -> tuple[FunctionDefinition, ...]:
        """Describe privileged sandbox administration through annotated local callables.

        Take no arguments; return definitions receiving WorkflowData and validated
        SandboxArguments under any caller-supplied WorkflowManager lock. Sandbox
        state remains owned by the globals module; changes last for this process.
        """
        def _add_sandbox(workflows: WorkflowData, args: SandboxArguments) -> EmptyFunctionResult:
            """Register args (SandboxArguments) through the existing sandbox owner.

            workflows (WorkflowData) supplies the owner context but is unused.
            Return EmptyFunctionResult; the caller owns any required manager lock.
            """
            addSandboxDirs({args.machine: args.path})
            return EmptyFunctionResult()

        def _remove_sandbox(workflows: WorkflowData, args: SandboxArguments) -> EmptyFunctionResult:
            """Remove the registration selected by args (SandboxArguments), retaining files.

            workflows (WorkflowData) supplies the owner context but is unused.
            Return EmptyFunctionResult; the caller owns any required manager lock.
            """
            removeSandboxDirs({args.machine: args.path})
            return EmptyFunctionResult()

        return (
            FunctionDefinition('add_sandbox', 'Add a sandbox directory for this server session; validation occurs on first use.', _add_sandbox,
                               idempotent=True, success_message='Sandbox directory added.'),
            FunctionDefinition('remove_sandbox', 'Remove an exact sandbox registration without deleting files.', _remove_sandbox,
                               idempotent=True, success_message='Sandbox directory removed.'),
        )

    def _maybeSimulateCrash(self, point):
        """Raise SimulatedCrash if point (str) matches the test hook; otherwise return None."""
        if point == self._test_crash_at:
            raise SimulatedCrash(point)
       
    def getManagerClasses(self) -> tuple[ActionClass, ...]:
        """List registered action categories for implementation discovery.

        Take no arguments. Return tuple[ActionClass, ...] in registration order;
        use getManager to retrieve each existing instance. No state changes or
        provider requests occur. Use WorkflowManager's lock while it is running.
        """
        return tuple(self.action_man)

    def getManager(self, action_class: ActionClass) -> ActionManager:
        """Retrieve the existing manager responsible for an action category.

        action_class (ActionClass) selects COMPUTE, TRANSFER, or API. Return
        that category's concrete ActionManager instance, without creating one,
        polling providers, or changing state. An unregistered category is an
        error. Call its public methods under WorkflowManager's lock while running;
        each manager owns its persistence and implementation-specific operations.
        """
        try:
            return self.action_man[action_class]
        except KeyError:
            raise ValueError(f'No action manager registered for {action_class!r}') from None

    def enqueueWorkflow(self, workflow, workflow_group=None, *, submission_key: str | None = None) -> int:
        """Persist a sequential workflow and assign all its action IDs without starting it.

        workflow (action | nonempty list[action]) supplies ordered definitions;
        workflow_group (str | None) is optional nonunique metadata. submission_key
        (str | None) is an exact, database-unique retry key. An existing key returns
        its original positive workflow ID without changing any records; None
        always creates a workflow. Return int, the workflow ID, not a stage index.
        Each action receives a distinct positive actions-table primary key.
        Dependency keys must already exist in earlier submissions or earlier
        stages of this workflow. Required canceled producers are rejected, while
        successful producers and noncanceled OR alternatives remain valid. A failed
        validation rolls back the whole chain. Each manager validates its action
        before any workflow/action records are created. Use WorkflowManager's
        lock while running.
        """
        if submission_key is not None and not isinstance(submission_key, str):
            raise TypeError('submission_key must be a string or None')

        with self.conn as conn:
            # Keep retry handling ahead of payload validation and insert the whole
            # chain atomically, including IDs for stages that may never execute.
            if submission_key is not None:
                existing = conn.execute('SELECT workflow_id FROM workflows WHERE submission_key = ?',
                                        (submission_key,)).fetchone()
                if existing is not None:
                    return existing['workflow_id']
            if not isinstance(workflow, list):
                workflow = [workflow]
            assert len(workflow) > 0

            # Let each owning manager validate its stages before persistence;
            # retain the validated instances without knowing action-specific rules.
            workflow = [self.getManager(actionClass(action)).validateAction(action) for action in workflow]

            # Persist the validated chain atomically, including dependency checks
            # against producers inserted earlier in this transaction.
            now = int(time.time())
            workflow_id = conn.execute(
                'INSERT INTO workflows(workflow_group, submission_key, workflow_stage, workflow_status, last_status_change) '
                'VALUES (?, ?, -1, ?, ?)',
                (workflow_group, submission_key, ActionStatus.PENDING.name, now),
            ).lastrowid
            def knownProducerNotCanceled(key: str) -> bool:
                """Validate key (str) and return the inverse cancellation-specific flag.

                Return bool: True if this key does not require canceled work.
                Failed producers alone return True. Raise ValueError for an
                unknown key, including self/forward references whose producer
                has not been inserted yet.
                """
                state = self._dependencyKeyState(conn, key)
                if not state['producer_is_known']:
                    raise ValueError(f'Unknown dependency key {key!r}; submit producers before dependent actions')
                return not state['depends_on_canceled_action']

            for stage, action in enumerate(workflow):
                condition = getattr(action, 'depends_on', None)
                depends_on_canceled_action = not evaluateDependencies(condition, knownProducerNotCanceled)
                if depends_on_canceled_action:
                    raise ValueError(f'Workflow stage {stage} requires canceled dependency producers')
                conn.execute(
                    'INSERT INTO actions(workflow_id, workflow_stage, action_class, action_type, action_status, '
                    'depends_on, producer_key, details, last_status_change) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)',
                    (workflow_id, stage, actionClass(action).name, type(action).__name__, ActionStatus.PENDING.name,
                     None if condition is None else json.dumps(condition), getattr(action, 'producer_key', None),
                     _ser(action), now),
                )
            return workflow_id

    def _dependencyKeyState(self, conn: sqlite3.Connection, key: str) -> dict[str, bool]:
        """Read producer existence, successful completion, and cancellation-specific blockage.

        conn (sqlite3.Connection) must be used inside this WorkflowData's connection
        context. key (str) is a nonunique producer label in this database.
        Return dict[str, bool]: producer_is_known means at least one registered
        action publishes this key; producer_has_completed means at least one
        matching producer completed successfully. depends_on_canceled_action
        means the key is known but all producers have action/workflow cancellation
        recorded and none succeeded. Unknown keys return False for every field;
        callers check producer_is_known separately. Failed producers alone do
        not set either completion or cancellation. No remote calls or writes occur.
        """
        row = conn.execute("""
            SELECT COUNT(*) > 0 AS producer_is_known,
                   COALESCE(MAX(a.action_status = 'COMPLETED'), 0) AS producer_has_completed,
                   COUNT(*) > 0 AND NOT COALESCE(MAX(a.action_status = 'COMPLETED' OR (
                       a.action_status NOT IN ('CANCELING', 'CANCELED') AND
                       j.workflow_status NOT IN ('CANCELING', 'CANCELED'))), 0) AS depends_on_canceled_action
            FROM actions a JOIN workflows j ON j.workflow_id = a.workflow_id
            WHERE a.producer_key = ?
        """, (key,)).fetchone()
        return {field: bool(row[field]) for field in
                ('producer_is_known', 'producer_has_completed', 'depends_on_canceled_action')}

    def _reachableDependencyState(self, conn: sqlite3.Connection, restoring: set[int] | None = None) -> tuple[set[str], set[tuple[int, int]]]:
        """Find producer keys and stages reachable without relying on canceled work.

        conn is the caller's locked shared SQLite connection. restoring (set of
        workflow IDs | None) hypothetically permits these canceled workflows and
        their unfinished stages. Return (set of viable producer keys, set of
        (workflow ID, zero-based stage) pairs). Failed actions remain retryable;
        completed history always counts. No writes or provider calls occur.
        """
        restoring = set() if restoring is None else restoring
        rows = conn.execute('SELECT a.workflow_id, a.workflow_stage, a.action_status, a.depends_on, a.producer_key, '
                            'w.workflow_status FROM actions a JOIN workflows w ON w.workflow_id = a.workflow_id '
                            'ORDER BY a.action_id').fetchall()
        actions = [row for row in rows if row['action_status'] == 'COMPLETED' or row['workflow_id'] in restoring or (
            row['action_status'] not in ('CANCELING', 'CANCELED') and row['workflow_status'] not in ('CANCELING', 'CANCELED'))]
        keys = {row['producer_key'] for row in actions if row['action_status'] == 'COMPLETED' and row['producer_key'] is not None}
        reachable = {(row['workflow_id'], row['workflow_stage']) for row in actions if row['action_status'] == 'COMPLETED'}
        unresolved = [row for row in actions if row['action_status'] != 'COMPLETED']

        # Grow from successful history, never treating circular fallback
        # producers or a later stage as a source for their own prerequisites.
        while unresolved:
            remaining = []
            for row in unresolved:
                predecessor = (row['workflow_id'], row['workflow_stage'] - 1)
                condition = None if row['depends_on'] is None else json.loads(row['depends_on'])
                if (row['workflow_stage'] == 0 or predecessor in reachable) and evaluateDependencies(condition, keys.__contains__):
                    reachable.add((row['workflow_id'], row['workflow_stage']))
                    if row['producer_key'] is not None:
                        keys.add(row['producer_key'])
                else:
                    remaining.append(row)
            if len(remaining) == len(unresolved):
                break
            unresolved = remaining
        return keys, reachable

    def _resetUnfinishedWorkflowActions(self, conn: sqlite3.Connection, workflow_id: int,
                                       replacements: dict[int, ActionDefinition]) -> None:
        """Reset an unfinished workflow suffix and discard its old execution records.

        conn is the caller's shared SQLite transaction; workflow_id is a positive
        workflow ID. replacements maps its unfinished action IDs to previously
        validated definitions. Return None. Preserve completed history and IDs;
        clear the cancellation reason and mark the workflow/stages PENDING.
        Manager reset operations must use conn without committing or polling.
        """
        rows = conn.execute('SELECT * FROM actions WHERE workflow_id = ? ORDER BY workflow_stage', (workflow_id,)).fetchall()
        unfinished = [row for row in rows if row['action_status'] != 'COMPLETED']
        if not unfinished:
            raise ValueError(f'Workflow {workflow_id} has no unfinished actions')
        first_stage = unfinished[0]['workflow_stage']
        if any(row['action_status'] == 'COMPLETED' for row in rows[first_stage:]):
            raise ValueError(f'Workflow {workflow_id} has completed actions after unfinished stages')
        now = int(time.time())
        for row in unfinished:
            self.getManager(ActionClass[row['action_class']]).resetActionForRestart(row['action_id'], conn)
            self._maybeSimulateCrash('restart_action_record_reset')
            action = replacements.get(row['action_id'])
            if action is None:
                conn.execute('UPDATE actions SET action_status = ?, last_status_change = ? WHERE action_id = ?',
                             (ActionStatus.PENDING.name, now, row['action_id']))
            else:
                conn.execute('UPDATE actions SET action_class = ?, action_type = ?, details = ?, action_status = ?, '
                             'last_status_change = ? WHERE action_id = ?',
                             (actionClass(action).name, type(action).__name__, _ser(action), ActionStatus.PENDING.name,
                              now, row['action_id']))
        conn.execute('UPDATE workflows SET workflow_stage = ?, workflow_status = ?, cancellation_reason = NULL, '
                     'last_status_change = ? WHERE workflow_id = ?', (first_stage, ActionStatus.PENDING.name, now, workflow_id))

    def _restoreDependencyCanceledWorkflows(self, conn: sqlite3.Connection) -> None:
        """Return viable dependency-canceled workflows to PENDING, transitively.

        conn is the caller's shared SQLite transaction. Return None. Consider
        only CANCELED/UnsatisfiableDependency workflows; User cancellations and
        still-CANCELING work remain untouched. Consumers still wait for actual
        successful completion through normal scheduling. If workers are still
        finishing or execution is unresolved, roll back this restoration batch
        and defer to the next progression pass; never start workers here.
        """
        candidates = {row[0] for row in conn.execute('SELECT workflow_id FROM workflows WHERE workflow_status = ? '
                      'AND cancellation_reason = ?', (ActionStatus.CANCELED.name, CancellationReason.UnsatisfiableDependency.name))}
        if not candidates:
            return
        actions = conn.execute('SELECT workflow_id, workflow_stage FROM actions WHERE action_status != ?',
                               (ActionStatus.COMPLETED.name,)).fetchall()
        candidates.intersection_update(row['workflow_id'] for row in actions)

        # Remove whole workflows with an impossible later stage before allowing
        # their earlier producers to revive other consumers.
        while candidates:
            _, reachable = self._reachableDependencyState(conn, candidates)
            blocked = {row['workflow_id'] for row in actions if row['workflow_id'] in candidates
                       and (row['workflow_id'], row['workflow_stage']) not in reachable}
            if not blocked:
                break
            candidates.difference_update(blocked)
        if not candidates:
            return

        # A local savepoint keeps the caller's explicit restart intact when an
        # automatically restored consumer still has a finishing worker.
        conn.execute('SAVEPOINT restore_dependency_workflows')
        try:
            for workflow_id in sorted(candidates):
                self._resetUnfinishedWorkflowActions(conn, workflow_id, {})
            conn.execute('RELEASE restore_dependency_workflows')
        except BaseException as exc:
            conn.execute('ROLLBACK TO restore_dependency_workflows')
            conn.execute('RELEASE restore_dependency_workflows')
            if isinstance(exc, (ValueError, RuntimeError)) and not isinstance(exc, SimulatedCrash):
                wfmanLog(f'Dependency workflow restoration deferred: {exc}')
            else:
                raise

    def restartWorkflow(self, workflow_id: int, replacements: dict[int, ActionDefinition] | None = None) -> None:
        """Restart a FAILED or CANCELED workflow, optionally replacing unfinished actions.

        workflow_id (positive int) selects an existing workflow. replacements
        (dict[int, ActionDefinition] | None) maps its global action IDs, not stage
        positions, to replacement definitions. None/{} retries original work.
        Replacements must preserve exact depends_on and producer_key values;
        completed actions are immutable. Return None. Reset the unfinished
        suffix to PENDING, retaining IDs, group, submission key and completed
        history; API sequences replay from operation zero. Revive viable
        dependency-canceled consumers, transitively, while retaining User
        cancellations. All database changes commit atomically before scheduling.
        Files and prior effects remain. Unresolved remote work or unfinished
        workers block restart. Use the running WorkflowManager's lock.
        """
        if type(workflow_id) is not int or workflow_id < 1:
            raise ValueError('workflow_id must be a positive integer')
        if replacements is None:
            replacements = {}
        if not isinstance(replacements, dict):
            raise TypeError('replacements must be an action-ID dictionary or None')
        with self.conn as conn:
            workflow = conn.execute('SELECT workflow_status FROM workflows WHERE workflow_id = ?', (workflow_id,)).fetchone()
            if workflow is None:
                raise ValueError(f'Workflow {workflow_id} does not exist')
            if workflow['workflow_status'] not in ('FAILED', 'CANCELED'):
                raise ValueError('Only FAILED or CANCELED workflows can be restarted')
            rows = {row['action_id']: row for row in conn.execute('SELECT * FROM actions WHERE workflow_id = ?', (workflow_id,))}

            # Validate every replacement before mutating manager/workflow state.
            validated = {}
            for action_id, action in replacements.items():
                if type(action_id) is not int or action_id not in rows:
                    raise ValueError(f'Action {action_id!r} does not belong to workflow {workflow_id}')
                row = rows[action_id]
                if row['action_status'] == 'COMPLETED':
                    raise ValueError(f'Completed action {action_id} cannot be replaced')
                action = self.getManager(actionClass(action)).validateAction(action)
                condition = None if row['depends_on'] is None else json.loads(row['depends_on'])
                if action.depends_on != condition or action.producer_key != row['producer_key']:
                    raise ValueError(f'Replacement action {action_id} must preserve depends_on and producer_key')
                validated[action_id] = action

            self._resetUnfinishedWorkflowActions(conn, workflow_id, validated)
            _, reachable = self._reachableDependencyState(conn)
            if any((workflow_id, row['workflow_stage']) not in reachable for row in rows.values()):
                raise ValueError('Workflow still requires canceled dependency producers; restart its producers first')
            self._restoreDependencyCanceledWorkflows(conn)
            self._maybeSimulateCrash('workflow_restart_records_reset')
        self._maybeSimulateCrash('workflow_restart_persisted')

    def _recordCancellationIntents(self, conn: sqlite3.Connection, workflow_ids: list[int],
                                   *, reason: CancellationReason | None = None) -> list[int]:
        """Persist requested cancellations and their dependency closure without provider calls.

        conn (sqlite3.Connection) is inside this WorkflowData's transaction. workflow_ids
        (list[int]) supplies positive workflow IDs to cancel. reason
        (CancellationReason | None) specifies their origin; None preserves a
        recorded reason or defaults to User for newly observed cancellations.
        Cascaded workflows use UnsatisfiableDependency. User always takes
        precedence, including explicit requests for already canceled workflows.
        Return sorted list[int] of affected
        CANCELING workflow IDs, not stage positions. All heads enter pending
        cancellation processing, including pending and completed ones. Action
        rows remain unchanged until that processing. All new intents commit with
        the caller's transaction; failed producers alone do not cascade.
        """
        requested = set(workflow_ids)
        pending = requested.copy()
        canceling = set()
        while True:
            # Persist one wave of workflow intents before evaluating consumers.
            # Their unfinished producers can no longer satisfy dependencies.
            for workflow_id in sorted(pending):
                workflow = conn.execute('SELECT workflow_status, cancellation_reason FROM workflows WHERE workflow_id = ?',
                                        (workflow_id,)).fetchone()
                if workflow is None:
                    raise ValueError(f'Unknown workflow_id: {workflow_id}')

                # Preserve explicit cancellations when later dependency waves
                # or observed action statuses revisit the same workflow.
                cancellation_reason = workflow['cancellation_reason']
                if workflow_id in requested and reason is not None and cancellation_reason != CancellationReason.User.name:
                    cancellation_reason = reason.name
                if cancellation_reason is None:
                    cancellation_reason = (CancellationReason.User if workflow_id in requested
                                           else CancellationReason.UnsatisfiableDependency).name
                status = (ActionStatus.CANCELED if workflow['workflow_status'] == ActionStatus.CANCELED.name
                          else ActionStatus.CANCELING)
                if workflow['workflow_status'] != status.name or workflow['cancellation_reason'] != cancellation_reason:
                    conn.execute('UPDATE workflows SET workflow_status = ?, cancellation_reason = ?, '
                                 'last_status_change = ? WHERE workflow_id = ?',
                                 (status.name, cancellation_reason, int(time.time()), workflow_id))
                if status == ActionStatus.CANCELING:
                    canceling.add(workflow_id)

            # Ordinary passes without canceled producers need no graph scan.
            conditions = conn.execute("""
                SELECT a.workflow_id, a.depends_on FROM actions a JOIN workflows j ON j.workflow_id = a.workflow_id
                WHERE j.workflow_status IN ('PENDING', 'ACTIVE')
                  AND a.action_status != 'COMPLETED' AND a.depends_on IS NOT NULL
            """).fetchall()
            if not conditions:
                return sorted(canceling)
            canceled_producer = conn.execute("""
                SELECT 1 FROM actions a JOIN workflows j ON j.workflow_id = a.workflow_id
                WHERE a.producer_key IS NOT NULL AND a.action_status != 'COMPLETED'
                  AND (a.action_status IN ('CANCELING', 'CANCELED') OR
                       j.workflow_status IN ('CANCELING', 'CANCELED')) LIMIT 1
            """).fetchone()
            if canceled_producer is None:
                return sorted(canceling)

            # Determine which producer chains remain possible, ignoring failure
            # but respecting cancellation and sequential stage ordering. Start
            # from successful history and grow forward. Mere noncanceled key
            # matches are insufficient: repeated keys can otherwise make a
            # consumer count itself, or a circular pair, as its own alternative.
            noncanceled_keys, _ = self._reachableDependencyState(conn)

            # A lost dependency in any future stage cancels the whole consumer
            # workflow, even when an earlier stage is currently executing.
            pending = set()
            for action in conditions:
                depends_on_canceled_action = not evaluateDependencies(
                    json.loads(action['depends_on']), noncanceled_keys.__contains__)
                if depends_on_canceled_action:
                    pending.add(action['workflow_id'])
            if not pending:
                return sorted(canceling)

    def cancelWorkflow(self, workflow_id: int) -> None:
        """Cancel a workflow and consumers requiring its unfinished producers.

        workflow_id (positive int) is a workflow database ID. Stop executing heads
        throughout the cancellation cascade. Record User for this workflow and
        UnsatisfiableDependency for cascaded consumers; preserve prior User
        reasons. Return None. Preserve successful
        action history and OR alternatives with another noncanceled producer. Persist
        the entire cascade before external calls; failures retain retryable intent
        across retries and recovery.
        Unknown IDs raise ValueError. Use WorkflowManager's lock while running.
        """
        if type(workflow_id) is not int or workflow_id < 1:
            raise ValueError('workflow_id must be a positive integer')
        with self.conn as conn:
            canceling = self._recordCancellationIntents(conn, [workflow_id], reason=CancellationReason.User)
        self._maybeSimulateCrash('workflow_cancellation_cascade_persisted')
        if canceling:
            self._maybeSimulateCrash('workflow_head_canceling_persisted')
            self.performPendingCancellations(canceling, raise_errors=True)

    def performPendingCancellations(self, workflow_ids=None, *, raise_errors=False):
        """Perform pending workflow cancellations locally or through their action managers.

        workflow_ids (list[int] | None) restricts positive workflow IDs; None selects
        every CANCELING workflow. raise_errors (bool, default False) propagates
        API errors instead of logging and retrying later. Return None. Completed
        historical actions remain unchanged; pending stages are canceled locally.
        Executing heads are canceled through their action managers. Dependency
        cascades are already persisted when cancellation intent is recorded.
        """
        with self.conn as conn:
            query = 'SELECT * FROM workflow_heads WHERE workflow_status = ?'
            params = [ActionStatus.CANCELING.name]
            if workflow_ids is not None:
                query += ' AND workflow_id IN (' + ','.join('?' for _ in workflow_ids) + ')'
                params.extend(workflow_ids)
            workflows = conn.execute(query, params).fetchall()

        for workflow in workflows:
            try:
                # Only executing heads need an action-manager request. PENDING
                # means no scheduling intent was issued. Confirmed completed/failed
                # history retains its actual outcome.
                action_id = workflow['head_action_id']
                head_status = ActionStatus[workflow['head_action_status']]
                executing = head_status in ActionStatusGroup.EXECUTING.value or head_status == ActionStatus.CANCELING
                resolved_status = head_status
                if executing:
                    manager = self.action_man[ActionClass[workflow['head_action_class']]]
                    # Issue cancellation once per accepted manager transition;
                    # its own worker retries maintain that intent afterward.
                    if (not manager.hasAction(action_id)
                            or manager.queryRecordedStatus(action_id)[0] not in (ActionStatus.CANCELING, ActionStatus.CANCELED)):
                        manager.cancelOrResumeCancelingAction(
                            action_id, recovery=(_unser(workflow['action_details']), workflow['workflow_id']))
                    resolved_status, _ = manager.queryRecordedStatus(action_id)
                    if resolved_status in ActionStatusGroup.EXECUTING.value or resolved_status == ActionStatus.CANCELING:
                        # Copy observed progress only after the action manager
                        # has recorded it. Workflow intent already makes a crash
                        # before this copy safe to recover.
                        if resolved_status != head_status:
                            with self.conn as conn:
                                conn.execute('UPDATE actions SET action_status = ?, last_status_change = ? WHERE action_id = ?',
                                             (resolved_status.name, int(time.time()), action_id))
                        continue

                self._maybeSimulateCrash('action_canceled_before_workflow_head_update')
                with self.conn as conn:
                    # Finish local bookkeeping atomically after the remote request
                    # resolves (or immediately when no provider work is required).
                    if resolved_status != head_status:
                        conn.execute('UPDATE actions SET action_status = ?, last_status_change = ? WHERE action_id = ?',
                                     (resolved_status.name, int(time.time()), action_id))
                    conn.execute('UPDATE actions SET action_status = ?, last_status_change = ? '
                                 'WHERE workflow_id = ? AND action_status = ?',
                                 (ActionStatus.CANCELED.name, int(time.time()), workflow['workflow_id'], ActionStatus.PENDING.name))
                    conn.execute('UPDATE workflows SET workflow_status = ?, last_status_change = ? WHERE workflow_id = ?',
                                 (ActionStatus.CANCELED.name, int(time.time()), workflow['workflow_id']))
            except SimulatedCrash:
                raise
            except Exception as exc:
                if raise_errors:
                    raise
                wfmanLog(f"Could not perform pending cancellation for workflow {workflow['workflow_id']}: {exc}")

    def workflowState(self, workflow_id):
        """Read a workflow and derive its head fields from the ordered action rows.

        workflow_id (int) is a positive workflow database ID. Return dict with the
        fields documented by listWorkflows; unknown IDs raise ValueError. Return
        only workflow/head metadata, without loading serialized action definitions.
        No execution or API poll occurs.
        """
        with self.conn as conn:
            result = conn.execute('SELECT workflow_id, workflow_group, submission_key, workflow_stage, workflow_status, cancellation_reason, '
                                  'last_status_change, head_action_id, head_action_class, head_action_type, '
                                  'head_action_status FROM workflow_heads WHERE workflow_id = ?', (workflow_id,)).fetchone()
            if result is None:
                raise ValueError(f'Workflow {workflow_id} does not exist')
            row = dict(result)
            row['workflow_status'] = ActionStatus[row['workflow_status']]
            row['cancellation_reason'] = (None if row['cancellation_reason'] is None
                                          else CancellationReason[row['cancellation_reason']])
            row['head_action_status'] = ActionStatus[row['head_action_status']]
            row['head_action_class'] = ActionClass[row['head_action_class']]
            return row

    def listWorkflows(self, workflow_id: int | None = None,
                      statuses: ActionStatus | list[ActionStatus] | None = None,
                      *, cancellation_reason: CancellationReason | None = None) -> list[dict]:
        """Return workflow state dictionaries, ordered by workflow ID.

        Args:
            workflow_id (int | None): Positive database workflow ID, not a list
                index. None selects all recorded workflows, including terminal
                records. An existing ID excluded by statuses returns no rows.
            statuses (ActionStatus | list[ActionStatus] | None): Allowed overall
                workflow statuses, as returned by workflowStatus. List entries are
                combined with OR and the ID/status filters with AND. None
                permits all statuses; [] matches none. COMPLETED means every
                step finished, not intermediate head-action completion.
            cancellation_reason (CancellationReason | None, keyword-only): Select
                one recorded cancellation origin, combined with other filters
                using AND. None imposes no reason filter, including uncanceled work.

        Returns:
            list[dict]: Matching workflowState dictionaries in ascending workflow_id
            order, or [] if nothing matches. The list positions are zero-based
            and are independent of workflow/action IDs. Each dictionary has:
                workflow_id (int): Positive workflow database key.
                workflow_group (str | None): Group supplied when enqueuing.
                submission_key (str | None): Optional database-unique submission
                    identifier, retained after completion/cancellation.
                workflow_status (ActionStatus): Persisted overall status; ACTIVE
                    includes scheduling, provider-held, and completed intermediate heads.
                cancellation_reason (CancellationReason | None): User for explicit
                    or observed root cancellations, UnsatisfiableDependency for
                    cascades, None when no cancellation has been recorded.
                workflow_stage (int): Zero-based action position, -1 before
                    the first action, or the action count after full completion.
                head_action_id (int | None): Positive action database key,
                    assigned at enqueue, independent of workflow_id; None after full completion.
                head_action_type (str | None): Action class name; 'NoneType'
                    after normal workflow completion.
                head_action_class (ActionClass): COMPUTE, TRANSFER, API, or NONE.
                head_action_status (ActionStatus): Exact recorded head status,
                    including SCHEDULING and intermediate COMPLETED.
                last_status_change (int | None): Recorded Unix timestamp in
                    whole seconds, not a guarantee of the last API poll time.

        Raises:
            ValueError: workflow_id is invalid or an explicit ID does not exist.
            TypeError: statuses or cancellation_reason has an unsupported type.

        This reads recorded state without polling or progressing workflows.
        Use the WorkflowManager lock when its background thread is running.
        """
        if workflow_id is not None and (type(workflow_id) is not int or workflow_id < 1):
            raise ValueError("workflow_id must be a positive integer")
        if isinstance(statuses, ActionStatus):
            statuses = [statuses]
        elif statuses is not None and (
            not isinstance(statuses, list) or any(not isinstance(status, ActionStatus) for status in statuses)
        ):
            raise TypeError("statuses must be an ActionStatus or a list of ActionStatus values")
        if cancellation_reason is not None and not isinstance(cancellation_reason, CancellationReason):
            raise TypeError('cancellation_reason must be a CancellationReason or None')
        with self.conn as conn:
            # Filter persisted workflow fields in SQL, retaining the error
            # for an unknown explicit ID even when a status filter is supplied.
            if workflow_id is not None and conn.execute('SELECT 1 FROM workflows WHERE workflow_id = ?', (workflow_id,)).fetchone() is None:
                raise ValueError(f'Workflow {workflow_id} does not exist')
            query = 'SELECT workflow_id FROM workflows'
            has_where = False
            params = []
            if workflow_id is not None:
                query += (' AND ' if has_where else ' WHERE ') + 'workflow_id = ?'
                has_where = True
                params.append(workflow_id)
            if statuses is not None:
                query += (' AND ' if has_where else ' WHERE ') + 'workflow_status IN (' + ','.join('?' for _ in statuses) + ')'
                params.extend(status.name for status in statuses)
                has_where = True
            if cancellation_reason is not None:
                query += (' AND ' if has_where else ' WHERE ') + 'cancellation_reason = ?'
                params.append(cancellation_reason.name)
            rows = conn.execute(query + ' ORDER BY workflow_id', params).fetchall()
            return [self.workflowState(row['workflow_id']) for row in rows]

    def listWorkflowDependencyGroups(self, workflow_id: int | None = None) -> list[list[dict]]:
        """Read connected groups of workflows from their declared action dependencies.

        workflow_id (positive int | None) selects its whole connected component;
        None includes all components. Unknown explicit IDs raise ValueError.
        Return list[list[dict]], preserving an outer singleton list when filtered.
        Groups are ordered by their smallest workflow ID and members by ID. Each
        workflow record contains:
            workflow_id (int): Owning workflow database ID, not a list position.
            producer_keys (list[dict]): Entries with action_id (positive global
                action database ID, not a stage index) and producer_key (str).
            dependency_conditions (list[dict]): Entries with action_id (int) and
                depends_on (str | nested AND/OR list), preserved without evaluation.
            workflow_status (ActionStatus): Recorded overall workflow state.
        Metadata lists follow stage order and omit unset fields; duplicate keys
        retain separate action entries. Include future stages and terminal history.

        Follow relationships in both directions, connecting consumers to every
        workflow publishing a referenced key. Shared labels alone do not connect
        producers without a consumer; workflow_group metadata does not affect
        grouping. Independent workflows form singleton groups; empty storage
        returns []. Read one database snapshot without unpickling definitions,
        polling providers, or changing state. Use the WorkflowManager lock while
        its background thread runs.
        """
        if workflow_id is not None and (type(workflow_id) is not int or workflow_id < 1):
            raise ValueError('workflow_id must be a positive integer')

        # Read normalized workflow/action metadata in one consistent snapshot.
        with self.conn as conn:
            rows = conn.execute('''
                SELECT w.workflow_id, w.workflow_status, a.action_id, a.producer_key, a.depends_on
                FROM workflows w LEFT JOIN actions a ON a.workflow_id = w.workflow_id
                ORDER BY w.workflow_id, a.workflow_stage
            ''').fetchall()

        summaries, producers, consumers = {}, {}, {}
        for row in rows:
            owner_id = row['workflow_id']
            if owner_id not in summaries:
                summaries[owner_id] = dict(workflow_id=owner_id, producer_keys=[], dependency_conditions=[],
                                           workflow_status=ActionStatus[row['workflow_status']])
            if row['producer_key'] is not None:
                summaries[owner_id]['producer_keys'].append(dict(action_id=row['action_id'], producer_key=row['producer_key']))
                producers.setdefault(row['producer_key'], set()).add(owner_id)
            if row['depends_on'] is not None:
                condition = json.loads(row['depends_on'])
                summaries[owner_id]['dependency_conditions'].append(dict(action_id=row['action_id'], depends_on=condition))
                # Expressions are already validated at enqueue time. Visit only
                # operand positions, retaining every AND/OR branch as a relation.
                operands = [condition]
                while operands:
                    operand = operands.pop()
                    if isinstance(operand, str):
                        consumers.setdefault(operand, set()).add(owner_id)
                    else:
                        operands.extend(operand[::2])
        if workflow_id is not None and workflow_id not in summaries:
            raise ValueError(f'Workflow {workflow_id} does not exist')

        # A consumed key connects all of its producers and consumers. A star
        # gives the same connected component without constructing every pair
        # when many workflows share a key. Unconsumed producer labels add no edges.
        neighbors = {owner_id: set() for owner_id in summaries}
        for key, consumer_ids in consumers.items():
            producer_ids = producers.get(key)
            if not producer_ids:
                continue
            participants = producer_ids | consumer_ids
            anchor = min(participants)
            for owner_id in participants - {anchor}:
                neighbors[anchor].add(owner_id)
                neighbors[owner_id].add(anchor)

        # Traverse complete components, then filter; selecting a downstream
        # workflow must retain its prerequisites, siblings and downstream branches.
        groups, visited = [], set()
        for root in summaries:
            if root in visited:
                continue
            component, pending = set(), [root]
            while pending:
                owner_id = pending.pop()
                if owner_id in visited:
                    continue
                visited.add(owner_id)
                component.add(owner_id)
                pending.extend(neighbors[owner_id] - visited)
            if workflow_id is None or workflow_id in component:
                groups.append([summaries[owner_id] for owner_id in sorted(component)])
                if workflow_id is not None:
                    break
        return groups

    def headActionStatus(self, workflow_id, *, force_poll=False, return_api_status=False):
        """Return the head action's ActionStatus, optionally with its API status.

        workflow_id (int) identifies a workflow database row. force_poll (bool,
        default False) requests earlier API polls for all ACTIVE/PROVIDER_HELD heads and copies
        their currently recorded statuses without waiting for provider replies.
        This does not submit actions or advance workflow steps. Poll failures
        are logged and leave the last known status in place.

        By default return the recorded head ActionStatus, including SCHEDULING
        and intermediate COMPLETED states. If return_api_status (bool, default
        False) is True, return
        (action_status, api_status), where api_status is a provider status
        string (for example 'queued') or manager-side submission reason
        ('INSUFFICIENT_WALLET_BALANCE'), or None before execution begins, before a remote status is known
        or when no head action exists. This is not the full API response body.
        Use workflowStatus to distinguish intermediate completion from a finished
        workflow. Access through WorkflowManager's lock while its thread is running.
        """
        state = self.workflowState(workflow_id)
        if force_poll:
            self.progressActiveActions(force_poll=True) #TODO: do we really want this query to force a polling of every action?
            state = self.workflowState(workflow_id)
        action_status = state['head_action_status']
        if not return_api_status:
            return action_status

        api_status = None
        if (state['head_action_class'] != ActionClass.NONE and state['head_action_id'] is not None
                and self.action_man[state['head_action_class']].hasAction(state['head_action_id'])):
            # Read the cached provider status without causing a second poll.
            _, api_status = self.action_man[state['head_action_class']].queryRecordedStatus(
                state['head_action_id']
            )
        return action_status, api_status

    def workflowStatus(self, workflow_id: int) -> ActionStatus:
        """Read the persisted overall status of a workflow without polling its head.

        workflow_id (int) is a positive workflow database ID, not a stage position.
        Return ActionStatus; unknown IDs raise ValueError. ACTIVE includes
        scheduling, provider-held, and completed intermediate heads. No workflow advancement,
        action deserialization, or API request occurs.
        """
        with self.conn as conn:
            row = conn.execute('SELECT workflow_status FROM workflows WHERE workflow_id = ?', (workflow_id,)).fetchone()
            if row is None:
                raise ValueError(f'Workflow {workflow_id} does not exist')
            return ActionStatus[row['workflow_status']]

    def _recordActionStatuses(self, updates: list[tuple[str, int, int]],
                              expected_status: ActionStatus | tuple[ActionStatus, ...]) -> None:
        """Atomically copy execution results into action rows and overall workflow status.

        updates (list[tuple[str, int, int]]) contains action-status enum names,
        Unix timestamps in seconds, and positive action IDs, respectively.
        expected_status (ActionStatus | tuple[ActionStatus, ...]) lists allowed
        prior recorded action states; a single state is also accepted.
        Return None. Ignore stale action updates, preserve workflow cancellation
        and other terminal outcomes, and only update the workflow's current head.
        SCHEDULING, ACTIVE, PROVIDER_HELD and COMPLETED heads correspond to ACTIVE
        workflows until progression advances beyond the final stage.
        """
        expected = (expected_status,) if isinstance(expected_status, ActionStatus) else expected_status
        with self.conn as conn:
            observed_cancellation = set()
            for status, timestamp, action_id in updates:
                changed = conn.execute('UPDATE actions SET action_status = ?, last_status_change = ? '
                                       'WHERE action_id = ? AND action_status IN (' + ','.join('?' for _ in expected) + ')',
                                       (status, timestamp, action_id, *(item.name for item in expected)))
                if changed.rowcount == 0:
                    continue

                if status in (ActionStatus.CANCELING.name, ActionStatus.CANCELED.name):
                    observed_cancellation.add(conn.execute('SELECT workflow_id FROM actions WHERE action_id = ?',
                                                           (action_id,)).fetchone()[0])

                # Keep the execution projection and overall outcome in one
                # transaction. A late poll must never clear cancellation intent.
                # A canceled head still needs workflow reconciliation to close
                # queued stages, so its workflow first records CANCELING.
                conn.execute("UPDATE workflows SET workflow_status = CASE WHEN ? = 'CANCELED' THEN 'CANCELING' ELSE "
                             '(SELECT workflow_status FROM action_status_mapping WHERE action_status = ?) END, '
                             'last_status_change = ? '
                             'WHERE (workflow_id, workflow_stage) = '
                             '(SELECT workflow_id, workflow_stage FROM actions WHERE action_id = ?) '
                             'AND workflow_status IN (?, ?)',
                             (status, status, timestamp, action_id, ActionStatus.PENDING.name, ActionStatus.ACTIVE.name))

            if observed_cancellation:
                self._recordCancellationIntents(conn, list(observed_cancellation))

    def progressWorkflows(self, condition: Tuple[str, list | None], *, max_starts: int | None = None):
        """Start or advance selected sequential workflows using their stored actions.

        condition is ('COMPLETE', None) to advance completed heads, or
        ('VALID_IN', list[int]) to start/advance specified workflow database IDs,
        or ('PENDING', None) for all pending workflows in ID order. max_starts
        (int | None) caps eligible starts in this pass; None is unlimited. Return
        None. Unsatisfied conditions remain PENDING without workers or capacity
        use. Persist SCHEDULING before dispatch; retain prior statuses and IDs.
        """
        pending_actions = []
        with self.conn as conn:
            # Select current heads without consulting any action-manager tables.
            query = ('SELECT workflow_id, workflow_stage, head_action_status FROM workflow_heads '
                     'WHERE head_action_class != ? AND workflow_status IN (?, ?)')
            params = [ActionClass.NONE.name, ActionStatus.PENDING.name, ActionStatus.ACTIVE.name]
            if condition == ('PENDING', None):
                query += ' AND workflow_status = ? AND head_action_status = ?'
                params.extend([ActionStatus.PENDING.name, ActionStatus.PENDING.name])
            elif condition == ('COMPLETE', None):
                query += ' AND head_action_status = ?'
                params.append(ActionStatus.COMPLETED.name)
            elif condition[0] == 'VALID_IN' and isinstance(condition[1], list):
                query += ' AND workflow_id IN (' + ','.join('?' for _ in condition[1]) + ')'
                query += ' AND head_action_status IN (?, ?)'
                params.extend([*condition[1], ActionStatus.PENDING.name, ActionStatus.COMPLETED.name])
            else:
                raise ValueError(f'Unknown condition {condition}')
            workflows = conn.execute(query + ' ORDER BY workflow_id', params).fetchall()
            completed = {}

            def completedProducer(key: str) -> bool:
                """Return whether key (str) has a successful producer, cached for this pass."""
                if key not in completed:
                    completed[key] = self._dependencyKeyState(conn, key)['producer_has_completed']
                return completed[key]

            for workflow in workflows:
                if max_starts is not None and len(pending_actions) >= max_starts:
                    break
                # PENDING selects its current action; COMPLETED advances once.
                # The -1 pre-start convention becomes stage zero on first start.
                stage = max(workflow['workflow_stage'], 0)
                if workflow['head_action_status'] == ActionStatus.COMPLETED.name:
                    stage += 1
                action = conn.execute('SELECT action_id, action_class, depends_on FROM actions WHERE workflow_id = ? AND workflow_stage = ?',
                                      (workflow['workflow_id'], stage)).fetchone()
                now = int(time.time())
                ready = action is None or evaluateDependencies(
                    None if action['depends_on'] is None else json.loads(action['depends_on']), completedProducer)
                workflow_status = (ActionStatus.COMPLETED if action is None else
                                   ActionStatus.ACTIVE if ready else ActionStatus.PENDING)
                head_stage = -1 if not ready and workflow['workflow_stage'] == -1 else stage
                conn.execute('UPDATE workflows SET workflow_stage = ?, workflow_status = ?, last_status_change = ? '
                             'WHERE workflow_id = ? AND (workflow_stage != ? OR workflow_status != ?)',
                             (head_stage, workflow_status.name, now, workflow['workflow_id'], head_stage, workflow_status.name))
                if action is None or not ready:
                    continue
                conn.execute('UPDATE actions SET action_status = ?, last_status_change = ? WHERE action_id = ?',
                             (ActionStatus.SCHEDULING.name, now, action['action_id']))
                # Blocked candidates require metadata only; load executable
                # definitions after eligibility and capacity have been checked.
                details = conn.execute('SELECT details FROM actions WHERE action_id = ?', (action['action_id'],)).fetchone()[0]
                pending_actions.append((ActionClass[action['action_class']], _unser(details),
                                        workflow['workflow_id'], action['action_id']))

        self._maybeSimulateCrash('workflow_head_scheduling_persisted')

        # Hand off the same durable IDs on initial submission and crash recovery.
        updates = []
        for action_class, action, workflow_id, action_id in pending_actions:
            wfmanLog(f'Initiating action of type {action_class.name} for {workflow_id}')
            manager = self.action_man[action_class]
            manager.startOrResumeAction(action, workflow_id, action_id)
            try:
                status, _ = manager.queryRecordedStatus(action_id)
            except SimulatedCrash:
                raise
            except Exception as exc:
                wfmanLog(f'Could not poll action {action_id} for workflow {workflow_id}: {exc}')
                continue
            updates.append((status.name, int(time.time()), action_id))
        self._maybeSimulateCrash('action_state_persisted_before_workflow_head_update')
        self._recordActionStatuses(updates, ActionStatus.SCHEDULING)

    def startWorkflows(self, workflow_ids: list | None = None):
        """Start dependency-ready pending workflows or automatically fill capacity.

        workflow_ids (list[int] | None) contains workflow database IDs. None considers
        all pending workflows in ID order, counting only eligible starts toward
        max_workflows_active. An explicit list bypasses that cap but still checks
        dependencies. Return None. Recover scheduling heads first; blocked work
        cannot hide ready workflows behind the automatic scheduling limit.
        """
        self.submitSchedulingActions()
        if workflow_ids is None:
            with self.conn as conn:
                count = conn.execute('SELECT COUNT(*) FROM workflows WHERE workflow_status IN (?, ?)',
                                     (ActionStatus.ACTIVE.name, ActionStatus.CANCELING.name)).fetchone()[0]
            self.progressWorkflows(('PENDING', None), max_starts=max(0, self.max_workflows_active - count))
        elif workflow_ids:
            self.progressWorkflows(('VALID_IN', workflow_ids))

    def progressActiveWorkflows(self):
        """Advance successfully completed heads to their next stage or workflow completion.

        Take no arguments; return None. Earlier action rows and their completion
        statuses remain available after the head advances.
        """
        self.progressWorkflows(('COMPLETE', None))

    def submitSchedulingActions(self):
        """Complete missing scheduling handoffs and copy accepted managers' recorded statuses.

        Take no arguments; return None without waiting for API work. A missing
        manager record requires the initial handoff using the original action ID
        and definition. Accepted managers maintain their own execution retries;
        this method only observes them. Constructor recovery explicitly resumes
        previous-session actions, including accepted submissions.
        """
        with self.conn as conn:
            workflows = conn.execute('SELECT * FROM workflow_heads WHERE head_action_status = ? AND workflow_status = ?',
                                (ActionStatus.SCHEDULING.name, ActionStatus.ACTIVE.name)).fetchall()
        updates = []
        for workflow in workflows:
            manager = self.action_man[ActionClass[workflow['head_action_class']]]
            action_id = workflow['head_action_id']
            # A failed initial handoff is a command failure, not a benign
            # status-read failure. Let it stop progression for explicit recovery.
            if not manager.hasAction(action_id):
                manager.startOrResumeAction(_unser(workflow['action_details']), workflow['workflow_id'], action_id)
            try:
                status, _ = manager.queryRecordedStatus(action_id)
            except SimulatedCrash:
                raise
            except Exception as exc:
                wfmanLog(f"Could not read action {action_id} for workflow {workflow['workflow_id']}: {exc}")
                continue
            updates.append((status.name, int(time.time()), action_id))
        self._recordActionStatuses(updates, ActionStatus.SCHEDULING)

    def progressActiveActions(self, force_poll=False):
        """Copy live-action statuses recorded independently by their action managers.

        force_poll (bool, default False) requests earlier supervisor API polls
        without waiting. Return dict[int, ActionStatus] mapping changed workflow
        IDs to their new head statuses. Log read failures and retain cached state.
        """
        with self.conn as conn:
            workflows = conn.execute('SELECT * FROM workflow_heads WHERE head_action_status IN '
                                "(SELECT action_status FROM action_status_groups WHERE group_name = 'LIVE') "
                                'AND workflow_status = ?', (ActionStatus.ACTIVE.name,)).fetchall()
        updates = {}
        recorded = []
        for workflow in workflows:
            manager = self.action_man[ActionClass[workflow['head_action_class']]]
            try:
                status, _ = manager.queryRecordedStatus(workflow['head_action_id'], force_update=force_poll)
            except SimulatedCrash:
                raise
            except Exception as exc:
                wfmanLog(f"Could not poll action {workflow['head_action_id']} for workflow {workflow['workflow_id']}: {exc}")
                continue
            if status.name != workflow['head_action_status']:
                updates[workflow['workflow_id']] = status
                recorded.append((status.name, int(time.time()), workflow['head_action_id']))
                wfmanLog(f"Progressed workflow {workflow['workflow_id']} action {workflow['head_action_type']} to {status.name}")
        self._recordActionStatuses(recorded, ActionStatusGroup.LIVE.value)
        return updates

    def progressActiveState(self, force_poll=False):
        """Observe action managers and advance completed workflow stages.

        force_poll (bool, default False) requests earlier polls without waiting.
        Return None. Existing workers progress independently of these calls.
        """
        self.submitSchedulingActions()
        self.progressActiveActions(force_poll=force_poll)
        self.performPendingCancellations()
        with self.conn as conn:
            self._restoreDependencyCanceledWorkflows(conn)
        self.progressActiveWorkflows()

    def countWorkflowsWithStatus(self, statuses: ActionStatus | list[ActionStatus]):
        """Count workflows matching any supplied persisted overall status.

        statuses (ActionStatus | list[ActionStatus]) selects overall workflow
        states. [] selects none. Return int including terminal records.
        SCHEDULING matches none because submitting workflows are ACTIVE.
        """
        if isinstance(statuses, ActionStatus):
            statuses = [statuses]
        elif not isinstance(statuses, list):
            raise TypeError('statuses must be an ActionStatus or list of ActionStatus')
        with self.conn as conn:
            return conn.execute('SELECT COUNT(*) FROM workflows WHERE workflow_status IN (' +
                                ','.join('?' for _ in statuses) + ')',
                                tuple(status.name for status in statuses)).fetchone()[0]

    def stopWorkers(self) -> None:
        """Take no arguments; signal all action managers' workers and return None.

        Does not cancel accepted remote jobs or alter durable workflow state.
        """
        for manager in self.action_man.values():
            manager.stopWorkers()

    def resumeActions(self) -> None:
        """Recover workflow cancellations before restoring ordinary execution supervision.

        Take no arguments; return None. CANCELING workflows use the same WorkflowData
        cancellation processing as initial cancellation, including heads that
        never started or have completed. Restore workers only for unfinished ACTIVE
        workflows. Do not submit pending stages or restart terminal workflows.
        """
        # Previous-session recovery is an explicit resume request. Normal
        # cancellation polls only observe intents already accepted by a manager.
        with self.conn as conn:
            canceling = conn.execute('SELECT * FROM workflow_heads WHERE workflow_status = ?',
                                     (ActionStatus.CANCELING.name,)).fetchall()
        for workflow in canceling:
            if workflow['head_action_id'] is None:
                continue
            manager = self.action_man[ActionClass[workflow['head_action_class']]]
            action_id = workflow['head_action_id']
            if manager.hasAction(action_id) and manager.queryRecordedStatus(action_id)[0] == ActionStatus.CANCELING:
                manager.cancelOrResumeCancelingAction(action_id,
                    recovery=(_unser(workflow['action_details']), workflow['workflow_id']))
        self.performPendingCancellations()
        with self.conn as conn:
            self._restoreDependencyCanceledWorkflows(conn)
            workflows = conn.execute('SELECT * FROM workflow_heads WHERE workflow_status = ? AND '
                                '(head_action_status IN '
                                "(SELECT action_status FROM action_status_groups WHERE group_name = 'EXECUTING') "
                                'OR head_action_status = ?)',
                                (ActionStatus.ACTIVE.name, ActionStatus.CANCELING.name)).fetchall()
        for workflow in workflows:
            action = _unser(workflow['action_details'])
            manager = self.action_man[ActionClass[workflow['head_action_class']]]
            if workflow['head_action_status'] == ActionStatus.CANCELING.name:
                manager.cancelOrResumeCancelingAction(workflow['head_action_id'], recovery=(action, workflow['workflow_id']))
            else:
                manager.startOrResumeAction(action, workflow['workflow_id'], workflow['head_action_id'])
