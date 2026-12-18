"""Durable execution of synchronous API operation sequences."""

import time
from dataclasses import replace
from typing import Literal
from .actions_base import ActionClass, ActionDefinition

from .action_manager import ActionManager, ActionStatus, SimulatedCrash, _unser
from .api_actions import APIAction, MachineAPIOperation
from .api_general import MachineRouteError, resolveMachineImplementation
from .action_info import ActionExecutionDetails, ManagedActionDetails, registerActionExecutionSchema
from .logging import wfmanLog
from .manager_config_models import ResourceLimits
from .database import DatabaseClosed, DatabaseFailed, LockedConnection
from .workers import Workers, WorkerInterrupted, checkForThreadCurrentWorkerInterruption


@registerActionExecutionSchema
class APIActionExecutionDetails(ActionExecutionDetails):
    """Manager-owned API sequence checkpoint and diagnostic.

    execution_type ('api') identifies this schema. next_operation is the
    zero-based index to execute next, equal to the operation count on completion.
    error is the retained diagnostic or None. Other fields inherit the common
    execution identity/status contract.
    """

    execution_type: Literal['api'] = 'api'
    next_operation: int
    error: str | None


class APIActions(ActionManager):
    """Own API action records and checkpoint each completed operation.

    Operations run on workers outside the caller's manager lock. Interrupted
    operations must be replay-safe; previously checkpointed operations are
    skipped. Ordinary operation failures mark the action FAILED.
    """

    def __init__(self, connection: LockedConnection, *, _test_crash_at: str | None = None,
                 workers: Workers | None = None, action_class: ActionClass = ActionClass.API,
                 resource_limits: ResourceLimits | None = None):
        """Create API action storage and shared status views on connection (LockedConnection).

        connection yields a SQLite connection with sqlite3.Row records and is
        owned by WorkflowData. All SQL access stays inside its context blocks.
        workers (Workers | None) supplies execution, default a new registry.
        _test_crash_at (str | None) selects a test-only crash boundary; default
        None disables injection. action_class is the owned action category.
        resource_limits supplies local compute capacity or None for defaults.
        Return None.
        """
        super().__init__(connection, action_class, workers=workers, _test_crash_at=_test_crash_at, resource_limits=resource_limits)
        with self.conn as conn:
            conn.execute('''CREATE TABLE IF NOT EXISTS api_actions (
                action_id INTEGER PRIMARY KEY REFERENCES actions(action_id),
                next_operation INTEGER NOT NULL DEFAULT 0
                    CHECK(typeof(next_operation) = 'integer' AND next_operation >= 0),
                last_update INTEGER NOT NULL,
                error TEXT
            )''')

    def validateAction(self, action: ActionDefinition) -> APIAction:
        """Validate an API action and return a copy with each machine route pinned."""
        action = super().validateAction(action)
        operations = []
        for index, operation in enumerate(action.operations):
            if isinstance(operation, MachineAPIOperation):
                try:
                    api_impl = resolveMachineImplementation(operation.machine, operation.api_impl)
                except MachineRouteError as exc:
                    raise MachineRouteError(f'API operation {index + 1} ({type(operation).__name__}): {exc}') from exc
                operation = replace(operation, api_impl=api_impl)
            operations.append(operation)
        return replace(action, operations=operations)

    def _resourceSlots(self, action: ActionDefinition, workflow_id: int) -> tuple[tuple[str, str, int], ...]:
        """Return the local compute pool for stored action and owning workflow_id.

        API sequences share one local slot each. No provider calls occur.
        """
        limits = self.resource_limits
        return (('compute', 'local', limits.compute.get('local', limits.default_compute)),)

    def _initializeExecution(self, conn, action_id: int, action: ActionDefinition) -> None:
        """Create a cursor for positive action_id in admission transaction conn.

        action is the stored APIAction. Return None without committing.
        """
        conn.execute('INSERT INTO api_actions(action_id, last_update) VALUES (?, ?)', (action_id, int(time.time())))

    def _executeAction(self, action_id: int) -> None:
        """Execute remaining operations sequentially for positive action_id; return None.

        The worker owns this call stack across user queries. It commits a
        cursor after each success without holding a database lock during the
        operation. Recovery replays the unfinished operation after a crash.
        A recorded CANCELING intent returns without replay; WorkerInterrupted
        propagates out of an interrupted call before _completeCancellation starts.
        """
        with self.conn as conn:
            row = conn.execute('SELECT a.action_status, a.details, a.workflow_id, e.next_operation '
                               'FROM workflow_action_records a JOIN api_actions e USING (action_id) '
                               'WHERE action_id = ? AND action_class = ?',
                               (action_id, self.action_class.name)).fetchone()
        if row['action_status'] != ActionStatus.SCHEDULING.name:
            return

        # Invalid persisted metadata or checkpoint bookkeeping errors belong to
        # worker recovery; only an exception from an operation fails the action.
        index = row['next_operation']
        action = _unser(row['details'])
        if not isinstance(action, APIAction):
            raise TypeError('Stored action must be an APIAction')
        if not 0 <= index <= len(action.operations):
            raise ValueError(f'Invalid next_operation {index} for {len(action.operations)} operations')
        for index in range(index, len(action.operations)):
            checkForThreadCurrentWorkerInterruption()
            operation = action.operations[index]
            if isinstance(operation, MachineAPIOperation):
                # An unavailable saved route must leave the checkpoint recoverable.
                resolveMachineImplementation(operation.machine, operation.api_impl)
            self._maybeSimulateCrash(f'api_operation_{index}_started')
            try:
                operation.execute(row['workflow_id'])
            except (WorkerInterrupted, SimulatedCrash, DatabaseClosed, DatabaseFailed):
                raise
            except Exception as exc:
                error = f'{type(exc).__name__}: {exc}'
                wfmanLog(f'API action {action_id} (workflow {row["workflow_id"]}), operation {index} failed: {error}')
                with self.conn as conn:
                    if self._finishAction(conn, action_id, ActionStatus.SCHEDULING, ActionStatus.FAILED):
                        conn.execute('UPDATE api_actions SET error = ?, last_update = ? WHERE action_id = ?',
                                     (error, int(time.time()), action_id))
                return
            self._maybeSimulateCrash(f'api_operation_{index}_completed')

            # Persist the next operation before continuing. Recovery replays
            # only effects whose checkpoint was not committed.
            with self.conn as conn:
                now = int(time.time())
                conn.execute('UPDATE api_actions SET next_operation = ?, last_update = ? WHERE action_id = ?',
                             (index + 1, now, action_id))
                if index + 1 == len(action.operations):
                    self._finishAction(conn, action_id, ActionStatus.SCHEDULING, ActionStatus.COMPLETED)
            self._maybeSimulateCrash(f'api_operation_{index}_checkpoint_persisted')
            checkForThreadCurrentWorkerInterruption()

        # Empty sequences also complete without leaving a scheduling record.
        if not action.operations or row['next_operation'] == len(action.operations):
            with self.conn as conn:
                self._finishAction(conn, action_id, ActionStatus.SCHEDULING, ActionStatus.COMPLETED)
        self._maybeSimulateCrash('api_action_completed')

    def _completeCancellation(self, action_id: int) -> None:
        """Acknowledge API-sequence cancellation after its operation has finished running.

        action_id (int) is its positive global ID. Return None after changing
        CANCELING to CANCELED. Keep the operation cursor and previous file effects;
        no remote cancellation or replay of the sequence is needed.
        """
        with self.conn as conn:
            self._finishAction(conn, action_id, ActionStatus.CANCELING, ActionStatus.CANCELED)

    def hasAction(self, action_id: int) -> bool:
        """Return whether positive int action_id has a stored API action record."""
        with self.conn as conn:
            return conn.execute('SELECT 1 FROM api_actions WHERE action_id = ?', (action_id,)).fetchone() is not None

    def getMaxActionId(self) -> int | None:
        """Take no arguments; return the highest stored int ID, or None if empty."""
        with self.conn as conn:
            return conn.execute('SELECT MAX(action_id) FROM api_actions').fetchone()[0]

    def queryRecordedStatus(self, action_id: int, *, force_update=False) -> tuple[ActionStatus, str | None]:
        """Read the recorded state of an API sequence.

        action_id (int) is its positive global ID. Return (ActionStatus, str | None):
        index 0 is recorded state; index 1 is the admission reason, if any. force_update (bool, default False) is accepted for interface
        compatibility and ignored. No polling or execution
        occurs. Raise ValueError for an unknown action ID.
        """
        with self.conn as conn:
            row = conn.execute('SELECT action_status, manager_held_reason FROM actions WHERE action_id = ? AND action_class = ?',
                               (action_id, self.action_class.name)).fetchone()
        if row is None:
            raise ValueError(f'Unknown action_id: {action_id}')
        return ActionStatus[row['action_status']], row['manager_held_reason']

    def updateStatuses(self) -> None:
        """Take no arguments; return None because there is no external state to poll."""

    def getLiveActions(self) -> list[dict]:
        """Take no arguments; return [] because API sequences never enter the LIVE group."""
        return []

    def _resetActionRecordForRestart(self, action_id, conn) -> None:
        """Discard a terminal API execution and its cursor inside the supplied transaction.

        action_id (positive int) is a global action ID; conn is the caller's
        locked shared SQLite connection. Return None for removed or absent
        records. New execution replays the whole sequence, including operations
        completed before its failure/cancellation. Reject nonterminal records.
        """
        conn.execute('DELETE FROM api_actions WHERE action_id = ?', (action_id,))

    def getActionDetails(self, action_id: int) -> ManagedActionDetails:
        """Read a complete API sequence and its recorded operation checkpoint.

        action_id (positive int) is the global action database ID. Return
        ManagedActionDetails with the validated APIAction dataclass and
        APIActionExecutionDetails: action/workflow IDs, class/status names,
        last_update (Unix seconds), next_operation (zero-based next operation,
        equal to the operation count on completion), error (str | None), and
        api_key/api_status (both None). Unknown IDs raise ValueError. No work
        executes; callers supply any running WorkflowManager lock.
        """
        with self.conn as conn:
            row = conn.execute('SELECT a.*, e.next_operation, e.error, MAX(e.last_update, a.last_status_change) AS last_update '
                               'FROM workflow_action_records a JOIN api_actions e USING (action_id) '
                               'WHERE action_id = ? AND action_class = ?',
                               (action_id, self.action_class.name)).fetchone()
            if row is None:
                raise ValueError(f'Unknown action_id: {action_id}')
            action = _unser(row['details'])
            return ManagedActionDetails(definition=action.getActionDetails(),
                execution=APIActionExecutionDetails.model_validate(dict(row, action_type=type(action).__name__,
                                                                         api_key=None, api_status=None, worker_failures=self._getWorkerFailures(action_id))))
