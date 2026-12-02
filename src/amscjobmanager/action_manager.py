import sqlite3
import pickle
from abc import ABC, abstractmethod
from enum import Enum
from threading import Event, RLock
from typing import Callable, Literal
import time
from pydantic import TypeAdapter

from .action_summaries import ActionSummaryType
from .actions_base import ActionDefinition
from .database import DatabaseClosed, DatabaseFailed, LockedConnection
from .action_info import ManagedActionDetails, ManagedActionSummary, hasActionSchema, WorkerFailure
from .manager_functions import FunctionDefinition
from .logging import wfmanLog
from .workers import (Workers, WorkerInterrupted, checkForThreadCurrentWorkerInterruption,
                      getThreadCurrentWorkerInterruptionEvent, clearThreadCurrentWorkerInterruptUnlessStopping)

MAX_WORKER_ATTEMPTS = 3
"""Maximum invocations per execution/cancellation loop and per completion-handoff loop."""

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
    map to ACTIVE workflows; other statuses map to themselves. Final workflow
    completion and cancellation intent remain explicit WorkflowData transitions.
    Existing views are retained; no action or workflow records are changed.
    """
    # Generate SQL literals exclusively from library enum names. The same group
    # definitions drive in-memory checks and database conditions without drift.
    memberships = ', '.join(f"('{group.name}', '{status.name}')"
                            for group in ActionStatusGroup for status in group.value)
    mapping = []
    for status in ActionStatus:
        workflow_status = ActionStatus.ACTIVE if (
            status in ActionStatusGroup.EXECUTING.value or status == ActionStatus.COMPLETED) else status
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

    The base supplies worker lifecycle handling. Subclasses own storage and
    explicitly pass execution/cancellation callables to the worker starters.
    Each worker owns its local retry budget; the manager retains failure lists
    only for exhausted loops. Execution progress is durable, while suspension
    lists last for this manager instance. WorkflowData uses the public interface.
    """

    def __init__(self, *, workers: Workers | None = None):
        """Initialize worker tracking and synchronization for an action manager.

        workers (Workers | None) is the registry used to launch and signal
        execution threads; None creates a registry for this manager. Return None.
        Subclass constructors must also open/create their own action records.
        This constructor neither starts actions nor defines a polling policy."""
        self.workers = workers if workers is not None else Workers()
        self._action_workers = {}
        self._worker_lock = RLock()
        self._suspended_worker_failures: dict[int, list[WorkerFailure]] = {}
        # Metadata reads can happen under the database lock. This separate lock
        # guards memory only and never acquires the lifecycle or database lock.
        self._worker_failure_lock = RLock()
        self._stopping = False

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

    def _startExecutionWorker(self, action_id: int, *, execute_action: Callable[[int], None],
                              complete_cancellation: Callable[[int], None]):
        """Start supplied execution work and hand off to cancellation when requested.

        action_id (int) is a positive, WorkflowData-issued ID with intent already
        recorded. execute_action (callable) takes that ID, recovers/executes work
        and persists progress until terminal or CANCELING. complete_cancellation
        (callable) takes the same ID and resolves persisted cancellation intent.
        Both return None and must allow WorkerInterrupted to propagate.

        Return the execution Worker handle without waiting, or None if recovery
        is suspended or stopped; reuse a live worker.
        After execution has finished running, a recorded CANCELING intent starts
        a separate worker with complete_cancellation, unless stopping. No execution
        or cancellation method names are required on the derived class.
        """
        def handoff() -> None:
            """Start supplied cancellation for the captured action_id if requested.

            Return None. Called after execution finishes under the shared worker
            lock, so no execution API call is still in progress at the handoff.
            """
            status, _ = self.queryRecordedStatus(action_id)
            if status == ActionStatus.CANCELING:
                self._startCancellationWorker(action_id, complete_cancellation=complete_cancellation, clear_suspension_at_start=True)

        return self._startWorker(action_id, execute_action, on_completion=handoff)

    def _startCancellationWorker(self, action_id: int, *, complete_cancellation: Callable[[int], None], clear_suspension_at_start: bool = False):
        """Start supplied cancellation work for a recorded cancellation request.

        action_id (int) is a positive global ID in CANCELING. complete_cancellation
        (callable) takes that ID, safely recovers/retries cancellation and persists
        its outcome, returning None when resolved. It must allow WorkerInterrupted
        to propagate on shutdown. clear_suspension_at_start (bool, default False) clears previous
        suspension only once a new cancellation worker is successfully registered.
        Return a Worker handle without waiting.

        Return None while recovery is suspended or stopped. Reuse an
        existing execution worker until its handoff, rather than running
        cancellation concurrently. With no live worker, start cancellation
        directly, including during constructor recovery.
        """
        def run_cancellation(record_id: int) -> None:
            """Clear the handled interrupt and run supplied cancellation for record_id.

            record_id (int) is the positive global action ID. Return None when
            the captured complete_cancellation callable resolves intent. Shutdown
            exits without changing durable intent or starting cancellation calls.
            """
            clearThreadCurrentWorkerInterruptUnlessStopping()
            complete_cancellation(record_id)

        return self._startWorker(action_id, run_cancellation, phase='cancellation', clear_suspension_at_start=clear_suspension_at_start)

    def _startWorker(self, action_id: int, operation, *, on_completion=None,
                     phase: Literal['execution', 'cancellation'] = 'execution', clear_suspension_at_start: bool = False):
        """Run an action operation with bounded execution and completion retries.

        action_id (positive int) identifies the recorded action. operation takes
        that ID and returns None when finished. on_completion (callable | None)
        takes no arguments and optionally hands execution off to cancellation
        after the operation finishes. phase ('execution' | 'cancellation') labels
        recorded errors. clear_suspension_at_start (bool, default False) clears previous
        failures only when accepting a new worker, as for a cancellation phase.
        Return a new/existing Worker, or None when stopped or suspended. Each loop allows three failed attempts regardless
        of intermediate checkpoints. Execution waits honor worker interruption;
        completion waits release the lifecycle lock and honor shutdown. Preserve
        simulated crashes for inspection and previous-session recovery.
        """
        with self._worker_lock:
            worker = self._action_workers.get(action_id)
            if worker is not None and not worker.future.done():
                return worker
            if worker is not None and isinstance(worker.future.exception(), SimulatedCrash):
                return worker
            if self._stopping:
                return None
            if self._getWorkerFailures(action_id) and not clear_suspension_at_start:
                return None

            # Register completion before execution can finish. Otherwise a fast
            # operation could make add_done_callback run its retries on the caller.
            registered = Event()

            def run() -> None:
                """Execute the captured operation with at most three failed attempts.

                Take no arguments and return None on completion, interruption or
                exhaustion. Recover from durable state on each attempt. Collect
                errors locally and publish them only on exhaustion; never retry
                storage failures or simulated crashes. Checkpoint writes do not replenish the budget.
                """
                registered.wait()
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

            def finished(future) -> None:
                """Clean up the completed worker and retry its optional cancellation handoff.

                future (Future) holds the operation outcome. Return None. Each
                handoff has its own three-attempt budget. Check ownership and
                shutdown under the lifecycle lock, releasing it before waits.
                Never discard a newer worker or retry simulated crashes.
                """
                failures = []
                for attempt in range(MAX_WORKER_ATTEMPTS):
                    with self._worker_lock:
                        if self._action_workers.get(action_id) is not worker:
                            return
                        if future.exception() is not None:
                            return
                        retry_handoff = False
                        try:
                            if on_completion is not None and not self._stopping and not worker.stop.is_set():
                                on_completion()
                        except SimulatedCrash:
                            return
                        except (WorkerInterrupted, DatabaseClosed, DatabaseFailed):
                            # Preserve durable intent; shutdown or repaired
                            # storage requires recovery with a new manager.
                            pass
                        except Exception as exc:
                            if self._action_workers.get(action_id) is not worker:
                                return
                            wfmanLog(f'Action worker handoff {action_id} failed (attempt {attempt + 1}/{MAX_WORKER_ATTEMPTS}): {type(exc).__name__}: {exc}')
                            failures.append(WorkerFailure(phase='handoff', timestamp=int(time.time()),
                                                          error=f'{type(exc).__name__}: {exc}'))
                            if attempt + 1 < MAX_WORKER_ATTEMPTS:
                                # The wait below is outside this lock, allowing
                                # explicit retry, cancellation and shutdown.
                                retry_handoff = True
                            else:
                                # Preserve an execution suspension if both
                                # independent loops exhausted their budgets.
                                self._recordWorkerFailures(action_id, failures)
                        else:
                            # A successful handoff can already own a replacement
                            # worker. Only clear this completed registration.
                            if self._action_workers.get(action_id) is not worker:
                                return
                            retry_handoff = False
                        # Control-flow exits never retry the handoff.
                        if self._stopping or worker.stop.is_set():
                            retry_handoff = False
                        if not retry_handoff:
                            if self._action_workers.get(action_id) is worker:
                                self._action_workers.pop(action_id, None)
                                self.workers.discard(action_id)
                            return
                    worker.stop.wait(self.worker_retry_delay)

            previous_worker = worker
            self.workers.discard(action_id)
            worker = self.workers.start(action_id, run)
            self._action_workers[action_id] = worker
            if clear_suspension_at_start:
                # Do this before releasing the registration gate, so a new
                # worker cannot publish failures that its own start then erases.
                with self._worker_failure_lock:
                    self._suspended_worker_failures.pop(action_id, None)
            if previous_worker is not None:
                # A waiting completion callback must promptly yield ownership.
                previous_worker.stop.set()
            worker.future.add_done_callback(finished)
            registered.set()
            return worker

    def _recordWorkerFailures(self, action_id: int, failures: list[WorkerFailure]) -> None:
        """Suspend an action by retaining the failures from an exhausted retry loop.

        action_id (positive int) is the global action ID. failures is a nonempty
        list[WorkerFailure] in attempt order, owned by the completed execution,
        cancellation or handoff loop. Return None. Append to any existing
        suspension so execution and handoff errors survive together. Store memory
        only; ordinary transient attempts never call this method.
        """
        with self._worker_failure_lock:
            self._suspended_worker_failures.setdefault(action_id, []).extend(failures)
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

    @abstractmethod
    def startOrResumeAction(self, action, workflow_id: int, action_id: int) -> None:
        """Start or recover an action's execution in the background.

        Called by WorkflowData when selecting a workflow stage or recovering its head.
        "Resume" restores supervision from persisted state after an unexpected
        worker failure in this instance, or manager reconstruction after shutdown
        or process failure. Workers retry internally with a bounded attempt
        budget; suspension requires retryActionWorker or a new cancellation phase.
        A stopped WorkflowManager instance cannot be restarted. Normal execution
        progresses independently; repeated calls reuse a live worker. This is not a workflow pause/resume operation.
        action (object) is the serializable action definition, used only if its
        record is missing. workflow_id (int) is the positive owning workflow ID;
        action_id (int) is the positive global action ID allocated by WorkflowData,
        not a workflow-stage index. Use that same ID during recovery.

        Return None after persisting intent and starting/reusing its worker;
        do not wait for submission or completion. Repeated calls retain the
        stored definition and progress and must not launch duplicate execution.
        Existing terminal records remain unchanged. Observe the outcome through
        queryRecordedStatus; all action-record transitions belong to this manager."""
        raise NotImplementedError

    @abstractmethod
    def cancelOrResumeCancelingAction(self, action_id: int, *, recovery: tuple[object, int] | None = None) -> None:
        """Request cancellation or recover a previously recorded cancellation.

        Called by WorkflowData for its current workflow stage, including recovery of
        interrupted cancellation. action_id (int) is the positive global action
        ID. recovery (tuple[object, int] | None) optionally supplies its stored
        definition at index 0 and positive workflow ID at index 1, allowing a
        missing action record to be restored. None requires an existing record.

        Return None after recording intent and signaling execution, or recording
        cancellation directly when no work needs to stop. Repeated calls must be
        safe. Do not submit new remote work or undo earlier file effects. The
        worker completes any necessary remote cancellation; queryRecordedStatus reports
        its outcome. WorkflowData separately updates the workflow's cancellation."""
        raise NotImplementedError

    @abstractmethod
    def hasAction(self, action_id: int) -> bool:
        """Check whether an action is recorded by this manager.

        action_id (int) is the positive global action ID, not a stage index.
        Return bool: True if its record exists, including a terminal record;
        False otherwise. Do not start execution or contact a provider."""
        raise NotImplementedError

    @abstractmethod
    def getMaxActionId(self) -> int | None:
        """Find the highest action ID in this execution manager's records.

        Take no arguments. Return int for the highest global action ID in this
        manager's records, including terminal actions, or None if there are no
        records. Queued stages may have higher IDs in WorkflowData's actions table;
        execution-manager records are only created when a stage is started.
        Do not allocate a new ID or change any record."""
        raise NotImplementedError

    @abstractmethod
    def queryRecordedStatus(self, action_id: int, *, force_update=False) -> tuple[ActionStatus, str | None]:
        """Read an action's recorded status and optionally request a provider poll.

        Used by WorkflowData to copy action state into its workflow head and by
        callers inspecting progress. action_id (int) is the positive global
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
        no longer SCHEDULING, ACTIVE, PROVIDER_HELD or CANCELING. This convenience method does
        not start workers, perform provider polls or advance workflow stages.
        Exceptions retained by a worker, including simulated crashes, propagate
        to the caller. Call outside locks needed by the worker."""
        while True:
            status, _ = self.queryRecordedStatus(action_id)
            with self._worker_lock:
                worker = self._action_workers.get(action_id)
            if worker is not None and worker.future.done():
                worker.future.result()
            if status not in ActionStatusGroup.EXECUTING.value and status != ActionStatus.CANCELING:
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
        Restore suspension if launching the replacement fails. Use the running
        WorkflowManager lock.
        """
        with self._worker_lock:
            if self._stopping:
                raise RuntimeError('This action manager is stopping; reopen the workflow database')
            worker = self._action_workers.get(action_id)
            if worker is not None and not worker.future.done():
                raise ValueError(f'Action {action_id} already has a running worker')
            details = self.getActionDetails(action_id)
            execution = details.execution
            if execution.action_status not in ('SCHEDULING', 'ACTIVE', 'PROVIDER_HELD', 'CANCELING'):
                raise ValueError(f'Action {action_id} is terminal; use workflow restart if appropriate')
            with self._worker_failure_lock:
                failures = self._suspended_worker_failures.pop(action_id, None)
            if failures is None:
                raise ValueError(f'Action {action_id} has no suspended worker failures awaiting recovery')
            try:
                self.startOrResumeAction(details.definition, execution.workflow_id, action_id)
            except BaseException:
                # An unsuccessful launch has not accepted a new recovery run.
                with self._worker_failure_lock:
                    self._suspended_worker_failures.setdefault(action_id, failures)
                raise

    def resetActionForRestart(self, action_id: int, conn: sqlite3.Connection) -> None:
        """Forget a finished execution so the same action ID can execute afresh.

        action_id (positive int) is a global action ID; a missing record is a
        no-op. conn is this manager's shared SQLite connection inside its
        caller's transaction. Return None. Subclasses validate terminal state
        and remove owned execution/accounting records without committing.
        Retain aggregate charges for prior executions. Reject live workers or
        nonterminal execution; never poll providers or cancel tasks here.
        """
        # Never wait for the worker lock while holding the database lock: a
        # finishing callback may hold that lock while waiting for the database.
        if not self._worker_lock.acquire(blocking=False):
            raise RuntimeError(f'Action {action_id} worker is still finishing; retry restart shortly')
        try:
            worker = self._action_workers.get(action_id)
            if worker is not None and not worker.future.done():
                raise RuntimeError(f'Action {action_id} worker is still running; retry restart shortly')
            self._resetActionRecordForRestart(action_id, conn)
            if worker is not None:
                worker.stop.set()
            with self._worker_failure_lock:
                self._suspended_worker_failures.pop(action_id, None)
            # A completed callback must not inspect a discarded execution or
            # interfere with a new worker using the same action ID.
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
        remote jobs remain running unless cancelOrResumeCancelingAction is requested separately."""
        with self._worker_lock:
            self._stopping = True
            # Also signal a completed worker whose handoff is waiting after a
            # failed replacement-thread start removed its registry entry.
            for worker in self._action_workers.values():
                worker.stop.set()
            self.workers.stop()
