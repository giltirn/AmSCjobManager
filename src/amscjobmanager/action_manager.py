import sqlite3
import pickle
import json
from abc import ABC, abstractmethod
from contextlib import nullcontext
from dataclasses import replace
from enum import Enum
from threading import RLock
from typing import Callable, Literal
import time
from pydantic import TypeAdapter

from .action_summaries import ActionSummaryType
from .actions_base import ActionClass, ActionDefinition, ComputeActionBase, actionClass
from .manager_config_models import ResourceLimits
from .database import DatabaseClosed, DatabaseFailed, LockedConnection
from .action_info import ManagedActionDetails, ManagedActionSummary, hasActionSchema, WorkerFailure
from .manager_functions import FunctionDefinition
from .logging import wfmanLog
from .workers import (Workers, WorkerInterrupted, checkForThreadCurrentWorkerInterruption,
                      getThreadCurrentWorkerInterruptionEvent)

MAX_WORKER_ATTEMPTS = 3
"""Maximum invocations per execution or cancellation worker."""

def _ser(obj):
    """Serialize an object for storage in an action or workflow record.

    obj (object) must support pickle serialization. Return bytes containing
    its serialized representation using the highest available pickle protocol.
    """
    return pickle.dumps(obj, protocol=pickle.HIGHEST_PROTOCOL)
def _unser(ser):
    """Restore an object from a serialized action or workflow record.

    ser (bytes) is trusted pickle data read from the manager's database.
    Return the stored object, whose type depends on the serialized definition.
    """
    return pickle.loads(ser)

class ActionStatus(Enum):
    PENDING = 0 #not yet started
    SCHEDULING = 1 #submission is in progress and must be reconciled after a crash
    ACTIVE = 2 #provider-owned work progressing normally, including queued/new jobs
    COMPLETED = 3 #action completed successfully
    FAILED = 4 #action failed
    CANCELED = 5 #cancellation was requested or the action was removed before submission
    CANCELING = 6 #cancellation intent is persisted but not yet reconciled
    PROVIDER_HELD = 7 #accepted work suspended by its provider; still live and cancellable
    WAITING = 8 #eligible for admission, before execution intent


class ActionStatusGroup(Enum):
    """Reusable action-state groups shared by Python checks and SQL views.

    Each value is a tuple of ActionStatus members. LIVE contains accepted work
    still monitored remotely. EXECUTING adds submission/reconciliation in
    progress; it does not imply that the provider is running a process.
    """

    LIVE = (ActionStatus.ACTIVE, ActionStatus.PROVIDER_HELD)
    EXECUTING = (ActionStatus.SCHEDULING, *LIVE)


def initializeActionStatusViews(connection: LockedConnection) -> None:
    """Create read-only SQL views for action groups and head-to-workflow mapping.

    connection (LockedConnection) supplies the shared SQLite connection. Return
    None. action_status_groups has group_name/action_status (str enum names),
    one row per membership. action_status_mapping has action_status/workflow_status
    (str enum names), one row per ActionStatus. EXECUTING and COMPLETED heads
    map to ACTIVE workflows and WAITING maps to PENDING. Final workflow
    completion and cancellation intent remain explicit WorkflowData transitions.
    """
    # Generate SQL literals exclusively from library enum names. The same group
    # definitions drive in-memory checks and database conditions without drift.
    memberships = ', '.join(f"('{group.name}', '{status.name}')"
                            for group in ActionStatusGroup for status in group.value)
    mapping = []
    for status in ActionStatus:
        workflow_status = ActionStatus.ACTIVE if (
            status in ActionStatusGroup.EXECUTING.value or status == ActionStatus.COMPLETED) else (
                ActionStatus.PENDING if status == ActionStatus.WAITING else status)
        mapping.append(f"('{status.name}', '{workflow_status.name}')")
    with connection as conn:
        conn.execute('CREATE VIEW IF NOT EXISTS action_status_groups(group_name, action_status) AS VALUES ' + memberships)
        conn.execute('CREATE VIEW IF NOT EXISTS action_status_mapping(action_status, workflow_status) AS VALUES ' + ', '.join(mapping))


class SimulatedCrash(RuntimeError):
    """Test-only exception raised at an explicitly requested crash boundary."""

    def __init__(self, point):
        """Create an exception identifying an injected crash boundary.

        point (str) names the test crash boundary and is retained as the point
        attribute. Return None; constructing the exception does not raise it.
        """
        self.point = point
        super().__init__(f"Simulated crash at {point}")
    
class ActionManager(ABC):
    """Workflow-facing action-manager interface, independent of storage schema.

    WorkflowData uses the public methods to start/cancel actions and observe their
    recorded state. It allocates every action ID and supplies the same ID during
    recovery; action managers never allocate or replace IDs.

    The base owns shared action storage and worker lifecycle handling.
    Subclasses own execution metadata and perform the execution and cancellation.
    Each worker owns its local retry budget; the manager retains failure lists
    only for exhausted loops. Execution progress is durable, while suspension
    lists last for this manager instance. WorkflowData uses the public interface.
    """

    def __init__(self, connection: LockedConnection, action_class: ActionClass, *,
                 workers: Workers | None = None, _test_crash_at: str | None = None,
                 resource_limits: ResourceLimits | None = None):
        """Initialize shared action storage and worker tracking.

        connection is the workflow database's locked SQLite connection.
        action_class identifies the category this manager owns. workers is an
        optional registry for launching threads. _test_crash_at selects an
        injected crash boundary, or None to disable injection. resource_limits
        supplies slot counts, defaulting to ResourceLimits defaults. Return None.
        """
        self.conn = connection
        self.action_class = action_class
        self.resource_limits = resource_limits if resource_limits is not None else ResourceLimits()
        self._test_crash_at = _test_crash_at
        initializeActionStatusViews(connection)
        with self.conn as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS actions (
                    action_id INTEGER PRIMARY KEY,
                    action_class TEXT NOT NULL,
                    action_type TEXT NOT NULL,
                    action_status TEXT NOT NULL,
                    depends_on TEXT,
                    producer_key TEXT,
                    api_impl TEXT,
                    details BLOB NOT NULL,
                    manager_held_reason TEXT,
                    last_status_change INTEGER NOT NULL
                )
            """)
            # Upgrade before workers recover. Version 1 stored routes as impl;
            # version 0 may still need them inferred. Commit the column, saved
            # definitions and format version together.
            version = conn.execute('PRAGMA user_version').fetchone()[0]
            if version > 3:
                raise ValueError(f'Workflow database format {version} is newer than supported format 3')
            if version < 2:
                from .api_actions import APIAction, MachineAPIOperation
                from .local_api import getMPILauncher

                conn.execute('BEGIN')
                columns = {column[1] for column in conn.execute('PRAGMA table_info(actions)')}
                if 'impl' in columns:
                    # SQLite cannot rewrite the column reference through
                    # workflow_action_records. The async managers recreate
                    # their execution views before recovering any workers.
                    conn.execute('DROP VIEW IF EXISTS computes_execution')
                    conn.execute('DROP VIEW IF EXISTS transfers_execution')
                    conn.execute('ALTER TABLE actions RENAME COLUMN impl TO api_impl')
                elif 'api_impl' not in columns:
                    conn.execute('ALTER TABLE actions ADD COLUMN api_impl TEXT')

                local_mpi_configured = getMPILauncher() is not None
                # Snapshot IDs so updates do not change the scan and only one
                # potentially large serialized definition is loaded at a time.
                routes = conn.execute('SELECT action_id, api_impl FROM actions WHERE action_class IN (?, ?) '
                                      'ORDER BY action_id', (ActionClass.COMPUTE.name, ActionClass.API.name)).fetchall()
                for action_id, api_impl in routes:
                    details = conn.execute('SELECT details FROM actions WHERE action_id = ?', (action_id,)).fetchone()[0]
                    action = _unser(details)
                    if isinstance(action, ComputeActionBase):
                        if api_impl is None:
                            api_impl = action.api_impl or getattr(action, 'impl', None)
                            if api_impl is None:
                                api_impl = 'iri'
                                if action.machine.lower() == 'local':
                                    needs_mpi = getattr(action, 'ranks_per_node', 1) > 1
                                    api_impl = 'mpi' if local_mpi_configured or needs_mpi else 'exec'
                        conn.execute('UPDATE actions SET api_impl = ?, details = ? WHERE action_id = ?',
                                     (api_impl, _ser(replace(action, api_impl=api_impl)), action_id))
                    elif isinstance(action, APIAction):
                        # Local filesystem operations have no launcher dependency.
                        operations = list(action.operations)
                        changed = False
                        for index, operation in enumerate(operations):
                            if isinstance(operation, MachineAPIOperation) and operation.api_impl is None:
                                api_impl = getattr(operation, 'impl', None)
                                if api_impl is None:
                                    api_impl = 'exec' if operation.machine.lower() == 'local' else 'iri'
                                operations[index] = replace(operation, api_impl=api_impl)
                                changed = True
                        if changed:
                            conn.execute('UPDATE actions SET details = ? WHERE action_id = ?',
                                         (_ser(replace(action, operations=operations)), action_id))
                conn.execute('PRAGMA user_version = 2')
            if version < 3:
                from .globus_transfer_action import GlobusTransfer
                from .globals import spoof_enabled

                # Existing Globus actions submitted through legacy IRI, or
                # through SPOOF when the database is opened in simulation.
                route = 'spoof' if spoof_enabled else 'iri'
                rows = conn.execute('SELECT action_id, details FROM actions WHERE action_class = ? '
                                    'AND action_type = ? AND api_impl IS NULL',
                                    (ActionClass.TRANSFER.name, GlobusTransfer.__name__)).fetchall()
                for action_id, details in rows:
                    action = _unser(details)
                    conn.execute('UPDATE actions SET api_impl = ?, details = ? WHERE action_id = ?',
                                 (route, _ser(replace(action, api_impl=route)), action_id))
                conn.execute('PRAGMA user_version = 3')
            conn.execute("""
                CREATE TABLE IF NOT EXISTS action_resources (
                    action_id INTEGER NOT NULL REFERENCES actions(action_id),
                    resource_kind TEXT NOT NULL,
                    resource_key TEXT NOT NULL,
                    PRIMARY KEY (action_id, resource_kind, resource_key)
                )
            """)
            conn.execute('CREATE INDEX IF NOT EXISTS action_resources_by_pool '
                         'ON action_resources(resource_kind, resource_key)')
            conn.execute('CREATE INDEX IF NOT EXISTS actions_by_producer_key ON actions(producer_key)')
            conn.execute('CREATE INDEX IF NOT EXISTS actions_by_class_and_status ON actions(action_class, action_status)')

        self.workers = workers if workers is not None else Workers()
        self._action_workers = {}
        self._worker_lock = RLock()
        self._suspended_worker_failures: dict[int, list[WorkerFailure]] = {}
        # Details may be read under the database lock.
        self._worker_failure_lock = RLock()
        self._stopping = False

    def _maybeSimulateCrash(self, point: str) -> None:
        """Raise SimulatedCrash at the configured point (str), or return None."""
        if point == self._test_crash_at:
            raise SimulatedCrash(point)

    def createAction(self, conn: sqlite3.Connection, action: ActionDefinition) -> int:
        """Insert a validated action as PENDING and return its new global ID.

        conn is the caller's locked SQLite transaction. action is the validated
        definition to store. Commit belongs to the caller.
        """
        condition = action.depends_on
        return conn.execute(
            'INSERT INTO actions(action_class, action_type, action_status, '
            'depends_on, producer_key, api_impl, details, last_status_change) VALUES (?, ?, ?, ?, ?, ?, ?, ?)',
            (self.action_class.name, type(action).__name__, ActionStatus.PENDING.name,
             None if condition is None else json.dumps(condition), action.producer_key, getattr(action, 'api_impl', None),
             _ser(action), int(time.time())),
        ).lastrowid

    def scheduleAction(self, conn: sqlite3.Connection, action_id: int) -> None:
        """Release the positive action_id for admission in the caller's transaction.

        conn is the locked SQLite connection that commits the workflow head.
        Set PENDING to WAITING and return None. The manager admits it on progress().
        """
        conn.execute('UPDATE actions SET action_status = ?, last_status_change = ? '
                     'WHERE action_id = ? AND action_class = ? AND action_status = ?',
                     (ActionStatus.WAITING.name, int(time.time()), action_id, self.action_class.name, ActionStatus.PENDING.name))

    worker_retry_delay = 30
    """Internal delay in seconds between unexpected worker failures and automatic retries."""

    def getMCPFunctions(self) -> tuple[FunctionDefinition, ...]:
        """Describe explicitly exposed MCP operations supplied by this implementation.

        Take no arguments. Return tuple[FunctionDefinition, ...], empty by
        default. Definitions contain annotated callables receiving the current
        manager explicitly. Discovery performs no provider requests or state changes.
        """
        return ()

    def getAdminFunctions(self) -> tuple[FunctionDefinition, ...]:
        """Describe operations requiring authenticated local administration.

        Take no arguments. Return tuple[FunctionDefinition, ...], empty by
        default. These definitions are never exposed as MCP tools; discovery
        performs no provider requests or state changes.
        """
        return ()

    def progress(self) -> None:
        """Reap finished workers and dispatch unfinished actions recorded by this manager.

        Take no arguments and return None without waiting for workers. Leave
        failed launches eligible for a later pass. Respect shutdown, suspension,
        and live workers, including execution workers interrupted by cancellation.
        """
        with self._worker_lock:
            if self._stopping:
                return
            for action_id, worker in list(self._action_workers.items()):
                # Preserve simulated crashes and unexpected Future exceptions
                # for inspection and waitForAction.
                if worker.future.done() and worker.future.exception() is None:
                    self.workers.discard(action_id)
                    del self._action_workers[action_id]

            for action_id, status in self._unfinishedActions():
                if action_id in self._action_workers:
                    continue
                if status == ActionStatus.WAITING and not self._admitAction(action_id):
                    continue
                # An execution suspension must not prevent an accepted
                # cancellation. Keep those errors until the new thread starts.
                canceling = status == ActionStatus.CANCELING
                failures = self._getWorkerFailures(action_id)
                supersedes_execution = canceling and bool(failures) and all(f.phase == 'execution' for f in failures)
                if failures and not supersedes_execution:
                    continue
                try:
                    self._startWorker(action_id, self._completeCancellation if canceling else self._executeAction,
                                      phase='cancellation' if canceling else 'execution',
                                      clear_suspension_at_start=supersedes_execution)
                except RuntimeError as exc:
                    wfmanLog(f'Could not launch worker for action {action_id}: {exc}. Will retry on the next pass.')

    def _unfinishedActions(self) -> list[tuple[int, ActionStatus]]:
        """Return (global action ID, ActionStatus) pairs for this manager's released work."""
        with self.conn as conn:
            rows = conn.execute("SELECT action_id, action_status FROM actions WHERE action_class = ? "
                                "AND action_status IN ('WAITING', 'SCHEDULING', 'ACTIVE', 'PROVIDER_HELD', 'CANCELING') "
                                'ORDER BY action_id', (self.action_class.name,)).fetchall()
        return [(row['action_id'], ActionStatus[row['action_status']]) for row in rows]

    def _admitAction(self, action_id: int) -> bool:
        """Admit a WAITING action by recording execution details and SCHEDULING atomically.

        action_id (int) is the positive global ID. Return True if admitted,
        False if blocked, invalid, or no longer waiting. No provider calls occur.
        Committed admissions can be recovered before a worker has started.
        """
        with self.conn as conn:
            row = conn.execute("SELECT details, workflow_id FROM workflow_action_records "
                               "WHERE action_id = ? AND action_class = ? AND action_status = 'WAITING'",
                               (action_id, self.action_class.name)).fetchone()
            if row is None:
                return False
            action = _unser(row['details'])

            # Resolve pool keys from the stored definition using local configuration.
            try:
                resources = self._resourceSlots(action, row['workflow_id'])
                # Count committed reservations in the same transaction as admission.
                # A blocked action leaves no reservation, so later actions can pass.
                for kind, key, limit in resources:
                    occupied = conn.execute("""
                        SELECT COUNT(*) FROM action_resources r JOIN actions a USING (action_id)
                        WHERE r.resource_kind = ? AND r.resource_key = ?
                          AND a.action_status IN ('SCHEDULING', 'ACTIVE', 'PROVIDER_HELD', 'CANCELING')
                    """, (kind, key)).fetchone()[0]
                    if occupied >= limit:
                        conn.execute("UPDATE actions SET manager_held_reason = 'RESOURCE_LIMIT' "
                                     "WHERE action_id = ? AND manager_held_reason IS NOT 'RESOURCE_LIMIT'", (action_id,))
                        return False

                reason = self._admissionGate(conn, action_id, action)
            except ValueError as exc:
                self._finishAction(conn, action_id, ActionStatus.WAITING, ActionStatus.FAILED)
                conn.execute('UPDATE actions SET manager_held_reason = ? WHERE action_id = ?', (str(exc), action_id))
                wfmanLog(f'Could not admit action {action_id}: {exc}')
                return False
            if reason is not None:
                conn.execute('UPDATE actions SET manager_held_reason = ? WHERE action_id = ? AND manager_held_reason IS NOT ?',
                             (reason, action_id, reason))
                return False
            self._initializeExecution(conn, action_id, action)
            conn.executemany('INSERT INTO action_resources(action_id, resource_kind, resource_key) VALUES (?, ?, ?)',
                             ((action_id, kind, key) for kind, key, _ in resources))
            conn.execute("UPDATE actions SET action_status = 'SCHEDULING', last_status_change = ?, manager_held_reason = NULL "
                         'WHERE action_id = ?', (int(time.time()), action_id))
        self._maybeSimulateCrash('action_intent_persisted')
        wfmanLog(f'Initiating action of type {self.action_class.name} (action {action_id})')
        return True

    def _resourceSlots(self, action: ActionDefinition, workflow_id: int) -> tuple[tuple[str, str, int], ...]:
        """Return distinct (pool kind, canonical key, capacity) tuples for admission.

        action is the stored definition; workflow_id is the positive owner ID
        used for path expansion. Empty means no pools. Do no provider I/O.
        """
        return ()

    def _admissionGate(self, conn: sqlite3.Connection, action_id: int, action: ActionDefinition) -> str | None:
        """Apply backend admission policy in conn, the active SQLite transaction.

        action_id is the positive ID of the stored action definition. Return a
        reason string to defer, or None to admit. Deferral leaves funds untouched.
        """
        return None

    def _finishAction(self, conn: sqlite3.Connection, action_id: int, expected: ActionStatus,
                      status: ActionStatus, *, api_status: str | None = None,
                      remote_work_submitted: bool = False) -> bool:
        """Record a terminal transition and settle reservations in one transaction.

        conn is the locked SQLite transaction. action_id is the positive global
        ID; expected is the prior state and status the terminal state.
        api_status is the last provider observation if available.
        remote_work_submitted indicates confirmed provider acceptance. Return
        whether the transition matched; a matching transition releases its slots
        at commit and settles any backend reservations.
        """
        changed = conn.execute('UPDATE actions SET action_status = ?, last_status_change = ?, manager_held_reason = NULL '
                               'WHERE action_id = ? AND action_status = ?',
                               (status.name, int(time.time()), action_id, expected.name)).rowcount
        if changed:
            self._settleAction(conn, action_id, api_status, remote_work_submitted=remote_work_submitted)
        return bool(changed)

    def _settleAction(self, conn: sqlite3.Connection, action_id: int, api_status: str | None, *,
                      remote_work_submitted: bool) -> None:
        """Settle backend reservations for positive action_id in SQLite transaction conn.

        api_status is the final provider observation, or None if unavailable.
        remote_work_submitted indicates confirmed provider acceptance. Return None.
        """
        return None

    @abstractmethod
    def _initializeExecution(self, conn: sqlite3.Connection, action_id: int, action: ActionDefinition) -> None:
        """Create execution details for action (definition) and its positive action_id.

        Use the manager's admission transaction conn (SQLite connection).
        Return None without committing.
        """
        raise NotImplementedError

    @abstractmethod
    def _executeAction(self, action_id: int) -> None:
        """Execute or resume recorded work for the positive global action ID. Return None when finished."""
        raise NotImplementedError

    @abstractmethod
    def _completeCancellation(self, action_id: int) -> None:
        """Resolve recorded cancellation for the positive global action ID and return None."""
        raise NotImplementedError

    def _startWorker(self, action_id: int, operation: Callable[[int], None], *,
                     phase: Literal['execution', 'cancellation'], clear_suspension_at_start: bool = False):
        """Launch a bounded retry worker for a recorded action.

        action_id (positive int) is its global ID. operation takes that ID and
        returns None when finished. phase labels diagnostic records.
        clear_suspension_at_start clears previous failures once launch succeeds.
        Return the registered Worker. The caller holds the lifecycle lock and
        has already checked that a new worker may start.
        """
        def run() -> None:
            """Execute the captured operation with at most three failed attempts.

            Take no arguments and return None on completion, interruption or
            exhaustion. Recover from durable state on each attempt. Collect
            errors locally and publish them only on exhaustion; never retry
            storage failures or simulated crashes. Checkpoint writes do not replenish the budget.
            """
            failures = []
            for attempt in range(MAX_WORKER_ATTEMPTS):
                try:
                    checkForThreadCurrentWorkerInterruption()
                    operation(action_id)
                except (WorkerInterrupted, DatabaseClosed, DatabaseFailed):
                    return
                except SimulatedCrash:
                    raise
                except Exception as exc:
                    wfmanLog(f'Action worker {action_id} failed (attempt {attempt + 1}/{MAX_WORKER_ATTEMPTS}): {type(exc).__name__}: {exc}')
                    failures.append(WorkerFailure(phase=phase, timestamp=int(time.time()),
                                                  error=f'{type(exc).__name__}: {exc}'))
                    if attempt + 1 < MAX_WORKER_ATTEMPTS:
                        # Poll requests do not shorten failure backoff. Both
                        # cancellation and shutdown set this interrupt signal.
                        interrupted = getThreadCurrentWorkerInterruptionEvent()
                        if interrupted.wait(self.worker_retry_delay):
                            return
                else:
                    return

            # Publish only exhaustion. Cancellation/shutdown can supersede
            # the final failed attempt; they retain their separate exit path.
            with self._worker_lock:
                if not self._stopping:
                    try:
                        checkForThreadCurrentWorkerInterruption()
                    except WorkerInterrupted:
                        return
                    self._recordWorkerFailures(action_id, failures)

        # Hold the lifecycle lock until registration and suspension clearing
        # finish. A fast failing worker takes the same lock to publish exhaustion.
        self.workers.discard(action_id)
        worker = self.workers.start(action_id, run)
        self._action_workers[action_id] = worker
        if clear_suspension_at_start:
            with self._worker_failure_lock:
                self._suspended_worker_failures.pop(action_id, None)
        return worker

    def _recordWorkerFailures(self, action_id: int, failures: list[WorkerFailure]) -> None:
        """Suspend an action by retaining the failures from an exhausted retry loop.

        action_id (positive int) is the global action ID. failures is a nonempty
        list[WorkerFailure] in attempt order from the execution or cancellation
        worker. Return None. Store the exhausted attempts in memory
        only; ordinary transient attempts never call this method.
        """
        with self._worker_failure_lock:
            self._suspended_worker_failures[action_id] = failures.copy()
        wfmanLog(f'Worker recovery suspended for action {action_id} after {len(failures)} failed {failures[0].phase} attempts; use retry_action_worker or cancel the workflow')

    def _getWorkerFailures(self, action_id: int) -> list[WorkerFailure]:
        """Read the suspended failure list without exposing its mutable container.

        action_id (positive int) identifies the action. Return a list copy of
        immutable WorkerFailure records, empty when no suspension exists. Read
        memory only, including while holding the database lock. The list contains
        exhausted loops only; errors from attempts still being retried are logged.
        """
        with self._worker_failure_lock:
            return self._suspended_worker_failures.get(action_id, []).copy()

    def requestCancellation(self, action_id: int, *, conn: sqlite3.Connection | None = None) -> ActionStatus:
        """Record cancellation for the positive global action ID and return its status.

        conn is an optional open transaction on the shared SQLite connection.
        PENDING and WAITING actions become CANCELED within that transaction,
        and already-canceling and terminal actions return their recorded status.
        An executing action requires conn=None so the manager can commit
        CANCELING before interrupting its worker. Supplying conn in that case
        raises ValueError without changing the action.
        """
        # A caller already holding the database lock must never acquire the
        # worker lock. Only the manager-owned transaction can signal a worker.
        with self._worker_lock if conn is None else nullcontext():
            with self.conn if conn is None else nullcontext(conn) as transaction:
                row = transaction.execute('SELECT action_status FROM actions WHERE action_id = ? AND action_class = ?',
                                          (action_id, self.action_class.name)).fetchone()
                if row is None:
                    raise ValueError(f'Unknown action_id: {action_id}')
                status = ActionStatus[row['action_status']]
                if status in (ActionStatus.PENDING, ActionStatus.WAITING):
                    self._finishAction(transaction, action_id, status, ActionStatus.CANCELED)
                    return ActionStatus.CANCELED
                elif status in ActionStatusGroup.EXECUTING.value:
                    if conn is not None:
                        raise ValueError(f'Action {action_id} is executing and requires cancellation outside the caller transaction')
                    status = ActionStatus.CANCELING
                else:
                    return status
                transaction.execute('UPDATE actions SET action_status = ?, last_status_change = ? WHERE action_id = ?',
                                    (status.name, int(time.time()), action_id))
            if status == ActionStatus.CANCELING:
                self._maybeSimulateCrash('action_canceling_persisted')
                self.workers.interrupt(action_id)
            return status

    @abstractmethod
    def hasAction(self, action_id: int) -> bool:
        """Check whether an action has execution metadata in this manager.

        action_id (int) is the positive global action ID, not a stage index.
        Return bool: True if execution metadata exists, including terminal records;
        False otherwise. Do not start execution or contact a provider."""
        raise NotImplementedError

    @abstractmethod
    def getMaxActionId(self) -> int | None:
        """Find the highest action ID in this execution manager's records.

        Take no arguments. Return int for the highest global action ID in this
        manager's records, including terminal actions, or None if there are no
        records. Queued stages may have higher IDs in the shared actions table;
        execution-manager records are only created when a stage is started.
        Do not allocate a new ID or change any record."""
        raise NotImplementedError

    @abstractmethod
    def queryRecordedStatus(self, action_id: int, *, force_update=False) -> tuple[ActionStatus, str | None]:
        """Read an action's recorded status and optionally request a provider poll.

        Used to request early polls and inspect progress. action_id (int) is the positive global
        action ID. force_update (bool, default False) requests an earlier API
        poll from an existing worker without waiting for its result. Managers
        without provider polling ignore this option. This method neither
        changes the configured poll interval nor starts/recovers an action.

        Return tuple[ActionStatus, str | None]: index 0 is the recorded action
        status; index 1 is its latest raw provider status, or None if unavailable
        or inapplicable. A requested poll may finish after this call returns,
        so the returned state can precede that poll. An unknown ID is an error."""
        raise NotImplementedError

    @abstractmethod
    def updateStatuses(self) -> None:
        """Request fresh provider status for this manager's ACTIVE actions.

        Take no arguments and return None. Wake existing workers to poll; do
        not wait for those polls, submit actions, or advance workflow stages.
        Read their eventual recorded results with queryRecordedStatus. Managers whose
        actions have no independently changing provider state do nothing."""
        raise NotImplementedError

    def waitForAction(self, action_id: int, check_freq=30) -> ActionStatus:
        """Block the caller until a started action finishes and return its status.

        action_id (int) is the positive global action ID; check_freq (float,
        default 30) is the delay in seconds between reading its recorded state.
        Return ActionStatus, normally COMPLETED, FAILED or CANCELED, once it is
        no longer WAITING, SCHEDULING, ACTIVE, PROVIDER_HELD or CANCELING. This convenience method does
        not start workers, perform provider polls or advance workflow stages.
        Exceptions retained by a worker, including simulated crashes, propagate
        to the caller. Call outside locks needed by the worker."""
        while True:
            status, _ = self.queryRecordedStatus(action_id)
            with self._worker_lock:
                worker = self._action_workers.get(action_id)
            if worker is not None and worker.future.done():
                worker.future.result()
            if status not in ActionStatusGroup.EXECUTING.value and status not in (ActionStatus.CANCELING, ActionStatus.WAITING):
                if worker is not None:
                    worker.future.result()
                return status
            time.sleep(check_freq)

    @abstractmethod
    def getLiveActions(self) -> list[dict]:
        """List LIVE actions and their monitoring information without provider requests.

        Take no arguments. Return list[dict], one entry per recorded action
        whose status is ACTIVE or PROVIDER_HELD (the LIVE group). Each entry has
        workflow_id (positive workflow ID, int), api_key (provider identifier, str or
        None), api_status (latest provider state, str or None), plus action-type
        details described by the implementation. List positions are not action
        IDs. API sequences remain SCHEDULING while running, so they are omitted."""
        raise NotImplementedError

    def validateAction(self, action: ActionDefinition) -> ActionDefinition:
        """Validate an action before persistence without performing API operations.

        action is a registered concrete Pydantic action dataclass. Return its validated
        instance, which may be a new object depending on the class's Pydantic
        configuration. Its curated summary must also use a registered schema.
        Validation errors propagate. Do not change database
        records, submit work or mutate the input. Managers may override this
        interface for action-specific checks that need no external operations,
        retaining the registered-type requirement.
        """
        if not hasActionSchema(type(action)):
            raise ValueError(f'Unregistered action: {type(action).__name__}')
        action = TypeAdapter(type(action)).validate_python(action)
        # Reject missing or unregistered summary schemas before storing work.
        TypeAdapter(ActionSummaryType).validate_python(action.getActionSummary())
        return action

    def retryActionWorker(self, action_id: int) -> None:
        """Resume recovery of an unfinished action without restarting its execution.

        action_id (positive int) is a global action database ID managed here.
        Return None after clearing suspension and starting its recovery worker.
        Require an exhausted retry-loop failure list and no running worker;
        reject terminal actions and stopped managers. Preserve status, provider
        name/ID, submission retry counters, API cursor and wallet accounting.
        Preserve suspension if launching the replacement fails. Use the running
        WorkflowManager lock.
        """
        with self._worker_lock:
            if self._stopping:
                raise RuntimeError('This action manager is stopping; reopen the workflow database')
            worker = self._action_workers.get(action_id)
            if worker is not None and not worker.future.done():
                raise ValueError(f'Action {action_id} already has a running worker')
            status, _ = self.queryRecordedStatus(action_id)
            if status not in (*ActionStatusGroup.EXECUTING.value, ActionStatus.CANCELING):
                raise ValueError(f'Action {action_id} is terminal; use workflow restart if appropriate')
            if not self._getWorkerFailures(action_id):
                raise ValueError(f'Action {action_id} has no suspended worker failures awaiting recovery')
            canceling = status == ActionStatus.CANCELING
            self._startWorker(action_id, self._completeCancellation if canceling else self._executeAction,
                              phase='cancellation' if canceling else 'execution',
                              clear_suspension_at_start=True)

    def resetActionForRestart(self, action_id: int, conn: sqlite3.Connection, replacement: ActionDefinition | None = None) -> None:
        """Forget a finished execution so the same action ID can execute afresh.

        action_id (positive int) identifies a pending, canceled, or failed
        action owned by this manager. conn is its SQLite connection inside the
        caller's transaction. replacement optionally supplies a validated
        definition while preserving dependencies and position. Return None after
        resetting to PENDING and deleting execution details without committing.
        Retain aggregate charges for prior executions. Reject live workers or
        nonterminal execution; never poll providers or cancel tasks here.
        """
        # Manager progression can hold the worker lock while opening a database
        # transaction. Fail promptly here to avoid reversing that lock order.
        if not self._worker_lock.acquire(blocking=False):
            raise RuntimeError(f'Action {action_id} worker is still finishing; retry restart shortly')
        try:
            worker = self._action_workers.get(action_id)
            if worker is not None and not worker.future.done():
                raise RuntimeError(f'Action {action_id} worker is still running; retry restart shortly')
            row = conn.execute('SELECT action_status FROM actions WHERE action_id = ? AND action_class = ?',
                               (action_id, self.action_class.name)).fetchone()
            if row is None or row['action_status'] not in ('PENDING', 'CANCELED', 'FAILED'):
                raise ValueError(f'Action {action_id} cannot be reset from its recorded state')
            self._resetActionRecordForRestart(action_id, conn)
            conn.execute('DELETE FROM action_resources WHERE action_id = ?', (action_id,))
            if replacement is None:
                conn.execute("UPDATE actions SET action_status = 'PENDING', last_status_change = ? WHERE action_id = ?",
                             (int(time.time()), action_id))
            else:
                conn.execute("UPDATE actions SET action_status = 'PENDING', last_status_change = ?, "
                             'action_class = ?, action_type = ?, api_impl = ?, details = ? WHERE action_id = ?',
                             (int(time.time()), actionClass(replacement).name, type(replacement).__name__,
                              getattr(replacement, 'api_impl', None), _ser(replacement), action_id))
            if worker is not None:
                worker.stop.set()
            with self._worker_failure_lock:
                self._suspended_worker_failures.pop(action_id, None)
            # Drop the old registration so the next admission can use this ID.
            self._action_workers.pop(action_id, None)
            self.workers.discard(action_id)
        finally:
            self._worker_lock.release()

    @abstractmethod
    def _resetActionRecordForRestart(self, action_id: int, conn: sqlite3.Connection) -> None:
        """Validate and remove this manager's terminal execution in one transaction.

        action_id (positive int) identifies a finished execution, or an absent
        record. conn is the caller's locked shared SQLite connection. Return
        None without committing or entering another connection context. Reject
        nonterminal execution; remove only owned records and retain prior charges.
        The base has excluded running workers before invoking this storage hook.
        """
        raise NotImplementedError

    def getActionSummary(self, action_id: int) -> ManagedActionSummary:
        """Read a curated action summary alongside recorded execution fields.

        action_id (positive int) is the global database ID, not a workflow ID
        or stage index. Return ManagedActionSummary containing summary (registered model)
        and execution (manager-owned registered metadata model).
        Unknown IDs raise ValueError. Do not execute work or poll providers.
        """
        details = self.getActionDetails(action_id)
        return ManagedActionSummary(summary=details.definition.getActionSummary(), execution=details.execution)

    @abstractmethod
    def getActionDetails(self, action_id: int) -> ManagedActionDetails:
        """Read a complete stored definition and its recorded execution metadata.

        action_id (positive int) is the global action database ID. Return a
        ManagedActionDetails Pydantic model containing definition (concrete
        action dataclass) and execution (manager-specific Pydantic record).
        Unknown IDs raise ValueError. Neither execute work nor contact providers;
        callers supply any running WorkflowManager lock.
        """
        raise NotImplementedError

    def stopWorkers(self) -> None:
        """Stop background action workers while preserving unfinished work for recovery.

        Called during manager shutdown. Take no arguments and return None after
        signaling workers; do not wait for them or change durable action state.
        Cooperative query waits and polling delays can wake promptly, while
        noninterruptible API calls may finish later. Persisted intent and progress
        allow a subsequent start/recovery to resume unfinished actions. Accepted
        remote jobs remain running unless requestCancellation is called separately."""
        with self._worker_lock:
            self._stopping = True
            self.workers.stop()
