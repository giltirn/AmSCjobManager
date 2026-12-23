"""Compute-job supervision and persistent machine-specific node-hour budgets."""

import math
import sqlite3
import time
from dataclasses import replace
from typing import Literal

from pydantic import BaseModel, Field, StrictStr

from .action_manager import ActionStatus, _unser
from .async_action_manager import AsyncActionManager
from .api_general import cancelJob, getJobState, findJobByName, resolveMachineImplementation, supportsOperation
from .compute_actions import ExecuteBatchScriptComputeAction, ExecuteJobComputeAction
from .actions_base import ActionDefinition, ComputeActionBase
from .logging import wfmanLog
from .job_state import JobState, TERMINAL_JOB_STATES

from .manager_functions import (
    ConfiguredMachineArguments, EmptyFunctionResult, FunctionArguments, FunctionDefinition,
)


class WalletFilter(FunctionArguments):
    """Optional machine (str | None) filters wallet names case-insensitively; None lists all."""

    machine: StrictStr | None = Field(default=None, description='Optional case-insensitive machine filter; omit for all recorded wallets. Missing wallets impose no limit.')


class WalletRechargeArguments(ConfiguredMachineArguments):
    """Required machine (str) and node_hours (finite positive number) specify an additive grant."""

    node_hours: float = Field(gt=0, allow_inf_nan=False, description='Positive node-hour grant; additive, do not blindly retry after a lost response.')


class ComputeWalletSummary(BaseModel):
    """One recorded machine budget, expressed in node-hours.

    enabled (bool) controls future reservations; available_node_hours (float)
    excludes reserved funds. reserved_node_hours (float) sums unsettled full
    reservations. updated_at (int) is Unix seconds for the last wallet mutation.
    """

    enabled: bool = Field(description='Whether new compute admissions require funds; missing wallets are unrestricted.')
    available_node_hours: float = Field(description='Unreserved machine balance, in node-hours.')
    reserved_node_hours: float = Field(description='Full unsettled compute reservations, in node-hours.')
    updated_at: int = Field(description='Last wallet mutation as Unix time in whole seconds.')


class ComputeWalletListing(BaseModel):
    """Wallets keyed by case-insensitive machine name; missing means unrestricted.

    result (dict[str, ComputeWalletSummary]) is empty when no wallets match.
    """

    result: dict[str, ComputeWalletSummary]


# Use ActionStatus names on the wire; its enum values are internal integers.
ComputeActionStatusName = Literal[tuple(status.name for status in ActionStatus)]


class ComputeActionFilter(FunctionArguments):
    """Optional AND-combined filters for records owned by the compute manager.

    action_id/workflow_id (positive int | None) are database IDs, not list/stage
    positions. machine (str | None) matches case-insensitively; api_status
    (str | None) matches exactly, preserving provider casing or manager reasons.
    statuses (list[ActionStatus name] | None) uses OR; None means all and [] none.
    No filter causes provider polling. Missing/unmatched records yield an empty list.
    """

    action_id: int | None = Field(default=None, gt=0, strict=True, description='Optional positive action database ID, not a stage/list index; unmatched IDs return an empty list.')
    workflow_id: int | None = Field(default=None, gt=0, strict=True, description='Optional positive owning workflow database ID; independent of action IDs.')
    machine: StrictStr | None = Field(default=None, description='Optional case-insensitive machine name; unknown machines return an empty list.')
    statuses: list[ComputeActionStatusName] | None = Field(default=None, description='Recorded action-status names, combined using OR; omit for all, [] for none. Includes SCHEDULING and PROVIDER_HELD. Combined with other filters using AND.')
    api_status: StrictStr | None = Field(default=None, description='Exact, case-sensitive provider status or manager reason, for example active or INSUFFICIENT_WALLET_BALANCE. Omit for all, including unknown/null statuses.')


class ComputeActionSummary(BaseModel):
    """Recorded compute identity, request, and execution state, without executable/script contents.

    action_id/workflow_id (int) are independent positive database IDs. machine,
    action_type, action_status (str) identify target, definition class, and stored
    ActionStatus name. api_key/api_status (str | None) are a provider job ID (not
    a credential) and provider status or manager reason; None means not recorded.
    nodes (int), time (str, requested walltime seconds), account/queue (str) are
    common request fields; empty account/queue may be valid for local execution.
    rundir (str) is the stored target-machine run directory, inherited by every
    compute action. Remote paths are not resolved locally.
    last_update/last_submission_attempt (int Unix seconds; latter nullable) are
    manager timestamps. submission_attempts (int) counts attempted API submissions;
    last_submission_error (str | None) is its most recent recorded diagnostic.
    exit_code (int | None) and exit_timestamp (float | None) describe the
    observed terminal process, with timestamp in Unix seconds.
    """

    action_id: int = Field(description='Positive global action database ID; not a workflow ID or stage/list position.')
    workflow_id: int = Field(description='Positive database ID of the owning workflow.')
    machine: str = Field(description='Target machine as recorded on the action.')
    api_impl: str | None = Field(default=None, description='Saved general API implementation, if the action uses one.')
    rundir: str = Field(description='Stored run directory on the target machine, without local path normalization.')
    action_type: str = Field(description='Stored compute definition class name, for example ExecuteJobComputeAction.')
    action_status: ComputeActionStatusName = Field(description='Recorded ActionStatus name; WAITING includes manager holds, ACTIVE includes provider-queued work.')
    api_key: str | None = Field(description='Recorded provider job identifier, not an authentication token; null before an ID is recovered or accepted.')
    api_status: str | None = Field(description='Recorded provider status with original casing, or manager reason such as INSUFFICIENT_WALLET_BALANCE; null if unknown.')
    nodes: int = Field(description='Requested number of compute nodes.')
    time: str = Field(description='Requested walltime in seconds, retained as the supplied string.')
    account: str = Field(description='Requested project/account; may be empty for local execution.')
    queue: str = Field(description='Requested scheduler queue; may be empty for local execution.')
    last_update: int = Field(description='Recorded manager timestamp as whole Unix seconds; not a provider execution-start time.')
    submission_attempts: int = Field(description='Number of attempted API submissions. Wallet waits do not consume attempts.')
    last_submission_attempt: int | None = Field(description='Last recorded submission-attempt time as whole Unix seconds, or null before any attempt.')
    last_submission_error: str | None = Field(description='Most recent recorded submission/status diagnostic, or null if none is retained.')
    exit_code: int | None = Field(default=None, description='Recorded process exit code, or null when unavailable.')
    exit_timestamp: float | None = Field(default=None, description='Recorded terminal status time in Unix seconds, or null when unavailable.')


class ComputeActionListing(BaseModel):
    """result (list[ComputeActionSummary]) contains matching records ordered by action_id.

    Includes manager-held, SCHEDULING, running/provider-queued/held, canceling and terminal
    manager records. Future workflow stages that have not reached this manager
    are absent. An empty result means no matches. No API calls or state changes occur.
    """

    result: list[ComputeActionSummary]


class ComputeActions(AsyncActionManager):
    """Manage compute jobs and optionally reserve their cost against machine wallets."""

    terminal_api_statuses = TERMINAL_JOB_STATES

    def __init__(self, connection, **kwargs):
        """Initialize compute execution and wallet tables without enabling any wallet.

        connection (LockedConnection) is the shared database owner. kwargs are
        AsyncActionManager supervision settings. Return None. Existing balances,
        reservations and settlements survive reopening; no configuration grants
        funds. Missing wallets impose no budget restriction.
        """
        # Provider-held compute jobs wait in the queue and do not occupy nodes.
        # TODO: Live-test Slurm dependency jobs to verify held/queued reporting.
        smap = {"new": ActionStatus.ACTIVE, "queued": ActionStatus.ACTIVE,
                "active": ActionStatus.ACTIVE, "held": ActionStatus.PROVIDER_HELD,
                "completed": ActionStatus.COMPLETED, "failed": ActionStatus.FAILED,
                "canceled": ActionStatus.CANCELED}
        super().__init__(connection, "computes", smap, **kwargs)
        with self.conn as conn:
            # Preserve existing executions when adding nullable exit details.
            columns = {row['name'] for row in conn.execute('PRAGMA table_info(computes)')}
            for column, sql_type in (('exit_code', 'INTEGER'), ('exit_timestamp', 'REAL')):
                if column not in columns:
                    conn.execute(f'ALTER TABLE computes ADD COLUMN {column} {sql_type}')
            conn.execute('''CREATE TABLE IF NOT EXISTS compute_wallets (
                machine TEXT PRIMARY KEY,
                enabled INTEGER NOT NULL CHECK(enabled IN (0, 1)),
                available_node_hours REAL NOT NULL CHECK(available_node_hours >= 0),
                updated_at INTEGER NOT NULL
            )''')
            conn.execute('''CREATE TABLE IF NOT EXISTS compute_wallet_actions (
                action_id INTEGER PRIMARY KEY REFERENCES actions(action_id),
                machine TEXT NOT NULL,
                nodes INTEGER NOT NULL CHECK(nodes > 0),
                requested_node_hours REAL NOT NULL CHECK(requested_node_hours > 0),
                reserved_node_hours REAL NOT NULL CHECK(reserved_node_hours >= 0),
                used_node_hours REAL NOT NULL DEFAULT 0 CHECK(used_node_hours >= 0),
                observed_at INTEGER,
                provider_status TEXT,
                settled INTEGER NOT NULL DEFAULT 0 CHECK(settled IN (0, 1))
            )''')

    def getMCPFunctions(self) -> tuple[FunctionDefinition, ...]:
        """Describe read-only compute action and wallet inspection.

        Take no arguments; return tuple[FunctionDefinition, ...] without querying state.
        """
        def _list_wallets(manager: ComputeActions, args: WalletFilter) -> ComputeWalletListing:
            """Read manager's wallets selected by validated args.machine; return the listing model."""
            return ComputeWalletListing(result=manager.getWallets(args.machine))

        def _list_actions(manager: ComputeActions, args: ComputeActionFilter) -> ComputeActionListing:
            """Query manager-owned compute records using validated args; return their summaries."""
            return manager.listActiveAndPastComputeActions(args)

        return (
            FunctionDefinition(
                'list_compute_wallets',
                'List persistent compute wallet balances for all machines or one selected machine. Missing wallets impose no limit.',
                _list_wallets, read_only=True, idempotent=True,
            ),
            FunctionDefinition(
                'list_active_and_past_compute_actions',
                'List recorded compute actions, including manager holds, scheduling, provider-queued or running work, and terminal history. Excludes future unstarted workflow stages; reads cached state without polling.',
                _list_actions, read_only=True, idempotent=True,
            ),
        )

    def listActiveAndPastComputeActions(self, filters: ComputeActionFilter | None = None) -> ComputeActionListing:
        """Read matching compute-manager records without polling or progressing work.

        filters (ComputeActionFilter | None) supplies optional ID, machine,
        action-status and API-status filters; None selects all records. Return
        ComputeActionListing with result ordered by action_id, as documented by
        ComputeActionSummary. Unknown IDs/machines or unmatched API-status values yield no matches.
        Include WAITING actions with a recorded manager hold reason and compute
        execution records. Unstarted future stages are excluded.
        Call under WorkflowManager's lock while it runs. No state or provider changes occur.
        """
        if filters is None:
            filters = ComputeActionFilter()
        if filters.statuses == []:
            return ComputeActionListing(result=[])

        # Filter execution records and held actions before deserializing definitions.
        conditions, parameters = [], []
        for column, value in (('action_id', filters.action_id), ('workflow_id', filters.workflow_id),
                              ('api_status', filters.api_status)):
            if value is not None:
                conditions.append(f'{column} = ?')
                parameters.append(value)
        if filters.machine is not None:
            conditions.append('(LOWER(machine) = ? OR machine IS NULL)')
            parameters.append(filters.machine.lower())
        if filters.statuses is not None:
            conditions.append('action_status IN (' + ','.join('?' for _ in filters.statuses) + ')')
            parameters.extend(filters.statuses)
        query = """SELECT * FROM (
            SELECT action_id, workflow_id, api_status, action_status, machine,
                   NULL AS waiting_details, NULL AS last_status_change
            FROM computes_execution
            UNION ALL
            SELECT action_id, workflow_id, manager_held_reason, action_status, NULL,
                   details, last_status_change
            FROM workflow_action_records WHERE action_class = 'COMPUTE' AND action_status = 'WAITING'
                AND manager_held_reason IS NOT NULL
        )"""
        if conditions:
            query += ' WHERE ' + ' AND '.join(conditions)
        query += ' ORDER BY action_id'
        with self.conn as conn:
            rows = conn.execute(query, parameters).fetchall()
            # The shared connection lock is reentrant. Hold it across selection
            # and detail reads so workers cannot change statuses after filtering.
            # The common compute summary includes the run directory; select
            # only the listing schema's documented fields from each summary.
            summaries = []
            for row in rows:
                if row['waiting_details'] is not None:
                    action = _unser(row['waiting_details'])
                    if filters.machine is not None and action.machine.lower() != filters.machine.lower():
                        continue
                    summary = dict(action.getActionSummary().model_dump(), action_id=row['action_id'],
                                   workflow_id=row['workflow_id'], action_type=type(action).__name__,
                                   action_status=row['action_status'], api_status=row['api_status'],
                                   api_key=None, last_update=row['last_status_change'], submission_attempts=0,
                                   last_submission_attempt=None, last_submission_error=None)
                else:
                    record = self.getActionSummary(row['action_id'])
                    summary = dict(record.summary.model_dump(), **record.execution.model_dump())
                summaries.append(ComputeActionSummary.model_validate(summary))
        return ComputeActionListing(result=summaries)

    def getAdminFunctions(self) -> tuple[FunctionDefinition, ...]:
        """Describe password-protected wallet administration commands.

        Take no arguments; return definitions whose local callables accept a
        ComputeActions instance and validated input, without capturing self.
        """
        def _enable_wallet(manager: ComputeActions, args: ConfiguredMachineArguments) -> EmptyFunctionResult:
            """Enable manager's wallet for args.machine; return an empty acknowledgment model."""
            manager.setWalletEnabled(args.machine, True)
            return EmptyFunctionResult()

        def _disable_wallet(manager: ComputeActions, args: ConfiguredMachineArguments) -> EmptyFunctionResult:
            """Disable manager's wallet for args.machine; return an empty acknowledgment model."""
            manager.setWalletEnabled(args.machine, False)
            return EmptyFunctionResult()

        def _recharge_wallet(manager: ComputeActions, args: WalletRechargeArguments) -> EmptyFunctionResult:
            """Grant args.node_hours to manager's args.machine wallet; return an empty result model."""
            manager.rechargeWallet(args.machine, args.node_hours)
            return EmptyFunctionResult()

        return (
            FunctionDefinition('enable_wallet', 'Enable compute budgeting for a machine; a new wallet starts at zero.',
                               _enable_wallet, idempotent=True, success_message='Compute wallet enabled.'),
            FunctionDefinition('disable_wallet', 'Disable compute budgeting for new submissions while retaining existing reservations.',
                               _disable_wallet, idempotent=True, success_message='Compute wallet disabled.'),
            FunctionDefinition('recharge_wallet', 'Add node-hours to a persistent compute wallet without changing whether it is enabled.',
                               _recharge_wallet, success_message='Compute wallet recharged.'),
        )

    def setWalletEnabled(self, machine: str, enabled: bool) -> None:
        """Enable or disable submission budgeting for one machine, without changing funds.

        machine (nonempty str) is case-insensitive. enabled (bool) controls future
        reservations. A new wallet starts at zero. Return None. Disabling does
        not release existing reservations; their unused funds still settle.
        Privileged server callers must authenticate before invoking this method.
        """
        # Validate the public request before modifying durable wallet state.
        if not isinstance(machine, str) or not machine.strip():
            raise ValueError('Wallet machine must be a nonempty string')
        if not isinstance(enabled, bool):
            raise ValueError('Wallet enabled must be a bool')
        machine = machine.lower()

        # Preserve any existing balance while changing the admission policy.
        # ON CONFLICT here means that if the new row's key (machine) already exists, just update the enabled and updated_at columns
        with self.conn as conn:
            conn.execute('''INSERT INTO compute_wallets VALUES (?, ?, 0, ?)
                ON CONFLICT(machine) DO UPDATE SET enabled = excluded.enabled,
                updated_at = excluded.updated_at''', (machine, enabled, int(time.time())))

    def rechargeWallet(self, machine: str, node_hours: float) -> None:
        """Add a positive node-hour grant to one persistent machine wallet.

        machine (nonempty str) is case-insensitive. node_hours (finite positive
        int | float) is stored directly as floating-point node-hours, without
        rounding to whole seconds. Return None. A missing wallet is
        created disabled. Recharging is additive, not idempotent: callers must
        not blindly retry after an uncertain response. No running jobs change.
        Privileged server callers must authenticate before invoking this method.
        """
        # Validate the public request before modifying durable wallet state.
        if not isinstance(machine, str) or not machine.strip():
            raise ValueError('Wallet machine must be a nonempty string')
        if (isinstance(node_hours, bool) or not isinstance(node_hours, (int, float))
                or not math.isfinite(node_hours) or node_hours <= 0):
            raise ValueError('Node-hours must be a finite positive number')
        node_hours = float(node_hours)
        machine = machine.lower()

        # Leave headroom for every outstanding reservation to be refunded.
        with self.conn as conn:
            row = conn.execute('''SELECT available_node_hours + COALESCE((SELECT SUM(reserved_node_hours)
                FROM compute_wallet_actions WHERE machine = ? AND settled = 0), 0.0)
                FROM compute_wallets WHERE machine = ?''', (machine, machine)).fetchone()
            if row is not None and not math.isfinite(row[0] + node_hours):
                raise ValueError('Wallet balance must remain finite')
            conn.execute('''INSERT INTO compute_wallets VALUES (?, 0, ?, ?)
                ON CONFLICT(machine) DO UPDATE SET
                available_node_hours = available_node_hours + excluded.available_node_hours,
                updated_at = excluded.updated_at''', (machine, node_hours, int(time.time())))

    def getWallets(self, machine: str | None = None) -> dict:
        """Return recorded wallet balances for all machines or one selected target.

        machine (str | None) filters case-insensitively; None lists all wallets.
        Return dict[str, dict] keyed by machine, empty for an unrecorded target.
        Each value contains enabled (bool), available_node_hours (float, funds
        after reservations), reserved_node_hours (float, unsettled reservations),
        and updated_at (int Unix seconds). Missing wallets mean no enforcement.
        No provider call, mutation or credential is required.
        """
        if machine is not None and (not isinstance(machine, str) or not machine.strip()):
            raise ValueError('Wallet machine must be a nonempty string or None')

        # Aggregate reservations without exposing mutable owner state.
        with self.conn as conn:
            query = '''SELECT w.*, COALESCE((SELECT SUM(reserved_node_hours) FROM
                compute_wallet_actions a WHERE a.machine = w.machine AND a.settled = 0), 0.0)
                AS reserved FROM compute_wallets w'''
            rows = conn.execute(query + (' WHERE w.machine = ?' if machine is not None else '') + ' ORDER BY w.machine',
                                () if machine is None else (machine.lower(),)).fetchall()
            return {row['machine']: {'enabled': bool(row['enabled']),
                    'available_node_hours': row['available_node_hours'],
                    'reserved_node_hours': row['reserved'],
                    'updated_at': row['updated_at']} for row in rows}

    def _resetActionRecordForRestart(self, action_id, conn) -> None:
        """Remove settled per-execution accounting before discarding a compute record.

        action_id (positive int) is a global compute action ID; conn is the
        caller's locked shared SQLite connection. Return None. Never refund an
        old execution again or change wallet balances. Reject unsettled usage;
        new execution will reserve funds under the wallet's current policy.
        """
        record = conn.execute('SELECT settled FROM compute_wallet_actions WHERE action_id = ?', (action_id,)).fetchone()
        if record is not None:
            if not record['settled']:
                raise ValueError(f'Action {action_id} has unsettled wallet accounting; cancel it before restarting')
            conn.execute('DELETE FROM compute_wallet_actions WHERE action_id = ?', (action_id,))
        super()._resetActionRecordForRestart(action_id, conn)

    def _resourceSlots(self, action, workflow_id: int) -> tuple[tuple[str, str, int], ...]:
        """Return the target compute pool for action (ComputeActionBase) and its owner ID.

        workflow_id (positive int) is unused. Each action requires one slot.
        """
        machine = action.machine.lower()
        limits = self.resource_limits
        return (('compute', machine, limits.compute.get(machine, limits.default_compute)),)

    def _admissionGate(self, conn: sqlite3.Connection, action_id: int, action) -> str | None:
        """Reserve node-hours for action (ComputeActionBase) in the admission transaction.

        conn is the shared SQLite transaction and action_id is the positive
        global ID. Return the wallet block reason if funds are insufficient,
        or None if the wallet is disabled or the debit succeeds.
        """
        machine = action.machine.lower()
        wallet = conn.execute('SELECT enabled, available_node_hours FROM compute_wallets WHERE machine = ?', (machine,)).fetchone()
        if wallet is None or not wallet['enabled']:
            return None
        try:
            cost = int(action.time) * action.nodes / 3600
        except (ValueError, OverflowError) as exc:
            raise ValueError('Requested node-hours must be finite and positive') from exc
        if not math.isfinite(cost) or cost <= 0:
            raise ValueError('Requested node-hours must be finite and positive')
        if wallet['available_node_hours'] < cost:
            return 'INSUFFICIENT_WALLET_BALANCE'

        conn.execute('UPDATE compute_wallets SET available_node_hours = available_node_hours - ?, updated_at = ? WHERE machine = ?',
                     (cost, int(time.time()), machine))
        conn.execute("""INSERT INTO compute_wallet_actions
            (action_id, machine, nodes, requested_node_hours, reserved_node_hours)
            VALUES (?, ?, ?, ?, ?)""", (action_id, machine, action.nodes, cost, cost))
        self._maybeSimulateCrash('wallet_reservation_recorded')
        return None

    def _settleAction(self, conn: sqlite3.Connection, action_id: int, api_status: str | None, *,
                      remote_work_submitted: bool) -> None:
        """Record final usage and refund the unused debit in SQLite transaction conn.

        action_id (positive int) identifies the compute action, api_status is its
        final provider observation or None, and remote_work_submitted indicates
        confirmed acceptance. Return None. Unfunded actions have no debit.
        """
        # Only an unsettled debit can be refunded. Without provider acceptance,
        # release the whole reservation without estimating an execution interval.
        record = conn.execute('SELECT * FROM compute_wallet_actions WHERE action_id = ? AND settled = 0',
                              (action_id,)).fetchone()
        if record is None:
            return
        now = int(time.time())
        used = 0.0
        if remote_work_submitted:
            used = self._estimateWalletUsage(conn, record, api_status, now, final=True)
        refund = record['reserved_node_hours'] - used

        # Commit the refund and settled marker with the terminal action status.
        conn.execute('UPDATE compute_wallets SET available_node_hours = available_node_hours + ?, updated_at = ? WHERE machine = ?',
                     (refund, now, record['machine']))
        conn.execute("""UPDATE compute_wallet_actions SET used_node_hours = ?, observed_at = ?,
                        provider_status = ?, settled = 1 WHERE action_id = ?""",
                     (used, now, api_status, action_id))
        self._maybeSimulateCrash('wallet_settlement_recorded')
        if record['reserved_node_hours']:
            wfmanLog(f'Compute wallet settled for action {action_id}: estimated {used:g} node-hours; refunded {refund:g}')

    def _recordStatusObservation(self, conn: sqlite3.Connection, action_id: int, api_status: str) -> None:
        """Update estimated usage for the accepted compute action after a status poll.

        conn is the caller's locked SQLite transaction. action_id is the positive
        global ID, and api_status is the observed provider status. Return None.
        """
        record = conn.execute('SELECT * FROM compute_wallet_actions WHERE action_id = ? AND settled = 0',
                              (action_id,)).fetchone()
        if record is None:
            return
        now = int(time.time())
        used = self._estimateWalletUsage(conn, record, api_status, now)
        conn.execute("""UPDATE compute_wallet_actions SET used_node_hours = ?, observed_at = ?,
                        provider_status = ? WHERE action_id = ?""",
                     (used, now, api_status, action_id))

    def _estimateWalletUsage(self, conn: sqlite3.Connection, record: sqlite3.Row,
                             api_status: str | None, now: int, *, final: bool = False) -> float:
        """Return estimated cumulative node-hours up to now (Unix seconds).

        conn is the locked SQLite transaction. record is an unsettled wallet
        reservation row for an accepted compute action. api_status is the raw
        provider status or None. final includes the interval leading to settlement.
        Read the recorded submission time as a fallback for the first observation.
        """
        previous_time = record['observed_at']
        if previous_time is None:
            submission = conn.execute('SELECT last_submission_attempt FROM computes WHERE action_id = ?',
                                      (record['action_id'],)).fetchone()
            previous_time = submission[0]

        # Charge uncertain execution intervals conservatively, capped at the
        # reservation. Repeated new, queued, or held observations cost nothing.
        used = record['used_node_hours']
        if previous_time is not None and (final or record['provider_status'] == 'active' or api_status == 'active'):
            used += max(0, now - previous_time) * record['nodes'] / 3600
        return min(record['reserved_node_hours'], used)

    def _recordProviderStatus(self, conn: sqlite3.Connection, action_id: int, observation: JobState | None) -> None:
        """Save state and any terminal details for action_id in SQLite transaction conn.

        action_id is the positive global ID. observation contains the state and
        optional exit details, or is None when unavailable. Return None.
        """
        super()._recordProviderStatus(conn, action_id, observation)
        if observation is not None and observation['state'] in TERMINAL_JOB_STATES:
            conn.execute('UPDATE computes SET exit_code = ?, exit_timestamp = ? WHERE action_id = ?',
                         (observation.get('exit_code'), observation.get('exit_timestamp'), action_id))

    def validateAction(self, action: ActionDefinition) -> ActionDefinition:
        """Validate action and return a compute definition with a pinned implementation."""
        action = super().validateAction(action)
        if isinstance(action, ComputeActionBase):
            route = resolveMachineImplementation(action.machine, action.api_impl)
            operation = {ExecuteJobComputeAction: 'executeJob',
                         ExecuteBatchScriptComputeAction: 'executeBatchJobCompat'}.get(type(action))
            if operation is not None and not supportsOperation(action.machine, route, operation):
                raise ValueError(f'{operation} is unavailable for implementation {route!r}')
            return replace(action, api_impl=route)
        return action

    def _queryStatusInternal(self, machine: str, api_key: str, api_impl: str | None = None) -> JobState:
        """Return JobState for job ID api_key (str) on machine (str) through api_impl (str | None)."""
        return getJobState(machine, api_key, api_impl=api_impl)

    def _findRemoteActionByName(self, machine: str, name: str, api_impl: str | None = None, *,
                                submitted_at: int | None = None) -> str | None:
        """Return the ID for job name on machine through api_impl, or None if absent.

        submitted_at is the recorded submission-attempt time in Unix seconds,
        or None if unavailable.
        """
        return findJobByName(machine, name, submitted_at=submitted_at, api_impl=api_impl)

    def _cancelActionInternal(self, machine: str, api_key: str, api_impl: str | None = None) -> None:
        """Cancel job ID api_key (str) on machine (str) through api_impl (str | None); return None."""
        cancelJob(machine, api_key, api_impl=api_impl)
