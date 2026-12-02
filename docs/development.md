# Development and tests

[Documentation home](../README.md#documentation)

## Source layout

| Location | Responsibility |
| --- | --- |
| `src/amscjobmanager/manager.py` | Background progression and application lock |
| `workflow_data.py` | Workflow records and progression |
| `action_manager.py` | Action records, durable intent, reconciliation, retry, and status mapping |
| `actions_base.py`, `compute_actions.py`, `globus_transfer_action.py` | Action descriptions and API wrappers |
| `api_general.py` | Implementation selection and shared convenience API |
| `globals.py` | Registered sandboxes and path policy |
| `iri_api/` | Provider definitions, discovery, authentication, resource/filesystem/compute/transfer requests |
| `local_api.py`, `spoof_api.py` | Local execution and simulated service behavior |
| `manager_config_models.py`, `manager_config.py` | Configuration schema and setup |
| `examples/` | Runnable usage examples |
| `test/` | Unit tests, local integration suites, explicit live scripts, and shared fixtures |

Install in editable mode as described in [installation](installation.md).

## Offline tests

The test tree separates isolated unit checks, local component integration, and
explicit live checks. See the [test guide](../test/README.md) for the directory
layout, required capabilities, and live-script commands.

From the repository root:

```bash
python test/run_tests.py unit
python test/run_tests.py integration
python test/run_tests.py all

# Select a filename, or inspect the selection without importing tests.
python test/run_tests.py integration --pattern test_scheduling_reconciliation.py -v
python test/run_tests.py all --list
```

The runner defaults to unit tests and launches every selected module in a fresh
process using the active Python interpreter. This isolates backend selection and
mutable library state: SPOOF modules can select their backend without affecting
IRI tests. It runs from the repository root, adds `test/` to child `PYTHONPATH`,
and starts children with the IRI backend unless a SPOOF module overrides it.
It returns nonzero if any selected module fails. Live scripts are never selected.

Ordinary unittest discovery remains available for unit tests:

```bash
python -m unittest discover -s test/unit -t test -v
```

For a specific integration case, use its package-qualified name:

```bash
PYTHONPATH=test python -m unittest integration.workflows.test_submission_keys -v
```

`test/live/` has no package initializer, so ordinary discovery from `test/`
does not descend into it. Use the runner for combined offline runs rather than
combining backend-dependent modules in one interpreter.

The scheduling tests inject crashes around persisted workflow/action intents,
remote submission, cancellation, and resource pre-checks. Resource tests verify
that downtime/query failures consume no attempt, restart recovery repeats the
check, and name recovery precedes availability checks. SPOOF tests verify mixed
action ordering without remote credentials. Path tests exercise namespace,
staging, and sandbox rules using controlled configuration.

Local-write tests exercise checked output paths, directory destinations,
symlink escapes, `/tmp`, explicit overrides, and the native/Globus download
fallback contract. SPOOF filesystem tests also cover its real local writes.
Local cancellation tests run real subprocesses and exercise queued cancellation,
child processes, signal escalation, races, handle cleanup, and workflow retries.
They also verify worker ownership of signals/status updates, immediate event
wakeups, and retained cancellation intent when a process exits before a retry.
Path-validation tests ensure that `~` is rejected before filesystem writes,
authentication, or submission, including unsafe overrides and configured paths.

Polling tests verify that repeated status failures preserve action/workflow
state, allow other workflows to finish, and recover without duplicate
submission. They also run the actual background loop to check thread and lock
availability, and confirm that simulated crashes are not swallowed as API errors.

## Local server integration

The optional MCP server has a local subprocess integration test:
`python test/run_tests.py integration --pattern test_mcp_server.py -v`.
Install `.[server]` with `python -m pip install -e '.[server]'` first. No separate
Uvicorn command is required: the test starts its own HTTP listener. It needs
loopback socket access and runs a real local sleep job, canceled in cleanup.
See [the server guide](server.md#test-locally) for environment setup and commands.
`test_manager_failures.py` also injects failures into the real background worker
to check lock release, logging, and shutdown with unfinished work. MCP tests
verify unavailable-manager errors, continued tool discovery, and rejection of
restart after failure. Constructor-recovery tests create a new manager against
the same database and verify that existing work resumes without resubmission.

## Manual live checks

Read each script before running it. These commands can authenticate, create
remote files, or submit real jobs/transfers, and some intentionally leave
artifacts for inspection. Supply a configuration with the necessary sandbox
roots, credentials, accounts, collections, and personal staging.

| Script | Invocation and effect |
| --- | --- |
| `test_iri_discovery.py` | `python test/live/iri/test_iri_discovery.py manager-config.json IMPLEMENTATION --refresh`; authenticates the selected provider, prompts for mappings, and updates its configuration cache. |
| `test_aurora_job_names_live.py` | `python test/live/iri/test_aurora_job_names_live.py manager-config.json --account PROJECT`; compares rejected/accepted names using real Aurora submissions and requests cancellation. |
| `test_iri_authorization.py` | `python test/live/iri/test_iri_authorization.py manager-config.json`; sets up credentials. PAT validation is local and does not prove server acceptance. Unknown provider definitions must already be cached. |
| `test_iri_api_smoke.py` | `python test/live/iri/test_iri_api_smoke.py manager-config.json MACHINE`; real resource/filesystem queries and a short compute submission followed by cancellation. |
| `test_iri_file_roundtrip.py` | `python test/live/iri/test_iri_file_roundtrip.py manager-config.json`; real upload/list/download across configured mounted filesystems. |
| `test_globus_file_roundtrip.py` | `python test/live/globus/test_globus_file_roundtrip.py manager-config.json`; real blocking transfers through the personal collection. |
| `test_globus_transfer_lookup.py` | `python test/live/globus/test_globus_transfer_lookup.py manager-config.json`; submits a labeled IRI transfer and compares its ID with direct Globus label discovery. Requires the configured Perlmutter/DTN route. |
| `test_globus_operations_live.py` | `python test/live/globus/test_globus_operations_live.py manager-config.json frontier`; verifies the first sandbox's Globus mapping, then tests all implemented Globus filesystem/transfer operations in a unique child directory. Requires transfer credentials and a reachable personal endpoint. |
| `test_iri_compute_execution.py` | `python test/live/iri/test_iri_compute_execution.py manager-config.json perlmutter ACCOUNT`; submits native and compatibility jobs. Also supports Aurora. |
| `test_local.py` | `python test/live/iri/test_local.py manager-config.json`; launches real local commands. |
| `examples/mpi_workflow.py` | `python examples/mpi_workflow.py manager-config.json local --ranks-per-node 4`; compiles and executes the bundled MPI reduction and verifies the downloaded result. See [example configuration and remote usage](../examples/README.md). |

The comprehensive Globus check exercises mkdir (with and without parents),
stat/type/missing-path queries, hidden-file listings, binary/text/empty-file
uploads and downloads in filesystem and Globus namespaces, direct personal
staging, file and recursive copies, task status, both label-lookup wrappers,
and cancellation. Downloads verify content, not just task acceptance. It keeps
remote files plus its `/tmp` and personal-staging directories for inspection;
known outstanding nonblocking copies are canceled on failure. It never chooses
a later sandbox if the first has no Globus route. It does not run compute jobs
or test chmod/rename/delete, which are not implemented as Globus wrappers.
`--timeout` (default 300 seconds) and `--poll-interval` (default 2 seconds)
control explicit polling/label lookup; existing blocking upload/download waits
are unchanged. A cancellation race is reported when a small task completes
before cancellation takes effect.

## Adding a compute or transfer action

For short filesystem preparation or processing, use the built-in
[`APIAction` operations](api_actions.md) rather than a custom compute action.
They run under `APIActions`, which implements `ActionManager` directly and owns
its operation cursor. `Workers` runs API calls and authentication while the
manager owns all database checkpoints. Long-running local tasks remain compute actions targeting
`local`.

Define a module-level, pickle-compatible dataclass inheriting
`ComputeActionBase` or `TransferActionBase`. Keep its fields as the durable
description of requested work, rather than open clients, threads, or connections.

Implement `initiateAction(workflow_id, name=None)` to submit via the API and return
the remote identifier. Pass `name` through to the provider: recovery depends on
the persisted name/label supplied by AsyncActionManager. Each new execution
gets a fresh `amscjm_<action_id>_<uuid>` name, retained unchanged through retries
and recovery. Explicit restart retains the action ID but replaces execution state. Submission should return
after acceptance so the manager can monitor asynchronously. API errors currently
raise exceptions; a richer result protocol has not been introduced.

`queryResourceStatus()` has no submission side effects. It returns `True` when
ready, `False` when submission should wait, or `None` when the action has no
reliable availability query. A query exception also defers submission. The
compute base implements the IRI/local query for both compute action types;
the transfer base currently returns `None`. Override it when a new action has a
better resource signal.

`getActionSummary()` returns a registered curated Pydantic model for Python and MCP callers.
`ComputeActionBase` supplies common machine/account/queue/time/nodes/rundir fields;
compute subclasses need no detail hook. Transfer summaries describe origin and
destination, and API summaries report operation count and class names.
`getActionDetails()` returns the concrete Pydantic dataclass, preserving all
fields and nested registered operations without revalidation. WorkflowData asks
each owning manager's `validateAction(action)` to validate all stages before
creating workflow/action records. The returned instances are persisted. The
default manager implementation uses `TypeAdapter(type(action)).validate_python(action)`
and validates the registered summary returned by `getActionSummary()`;
APIAction's `revalidate_instances='always'` configuration checks its current list,
including operations appended after construction. Managers can override this
method for their own input rules. Direct manager submissions also validate before
creating a new execution record, while recovery retains existing stored definitions.
The returned details and their schemas are generated by Pydantic rather than by
filtering a curated summary. The existing manager for that action class must
support its remote ID, status query, name lookup, and cancellation semantics.
If introducing a new action category, also extend `ActionClass`, `actionClass()`,
and WorkflowData's manager registry.

To expose a custom action definition through `get_action_info`, apply
`@registerActionSchema` (from `amscjobmanager.action_info`) above its Pydantic
`@dataclass` decorator. Every concrete action must register before submission or
inspection, with a unique single-string `Literal` field named `type`. Import
custom classes before server startup or database recovery. For example:

```python
@registerActionSchema
@dataclass(config=ConfigDict(extra="forbid"))
class CustomCompute(ExecuteJobComputeAction):
    type: Literal["custom_compute"] = field(default="custom_compute", kw_only=True)
    description: str = ""
```

The inherited `getActionDetails()` returns the concrete instance, including added fields.
`ActionInfo.definition` uses a registry-backed Pydantic field: its JSON Schema
advertises the registered action union directly. Dictionary/JSON validation uses
the discriminator to select a concrete class; native Python instances retain
their class without revalidation. Serialization preserves the concrete fields.
There is no generated `RegisteredActionInfo` subclass or instance conversion.
Registration grants no new submission permissions: the workflow input union
continues to accept only explicitly supported built-in stages. Register before
server startup: clients may cache discovered schemas, and later registrations
do not send a tool-change notification. Definitions come
from WorkflowData's stored actions; execution details come from manager public
interfaces. There is no database schema change.

Execution details use the same mechanism. Each manager defines its own
`ActionExecutionDetails` subclass in its implementation module and registers it
with `@registerActionExecutionSchema`, using a unique literal `execution_type`:

```python
from typing import Literal
from amscjobmanager.action_info import ActionExecutionDetails, registerActionExecutionSchema

@registerActionExecutionSchema
class CustomExecutionDetails(ActionExecutionDetails):
    """Recorded provider progress in addition to common action execution fields."""

    execution_type: Literal["custom_execution"] = "custom_execution"
    provider_phase: str
```

Return this concrete model as `ManagedActionDetails.execution`. Both
`ManagedActionDetails` and `ActionInfo` advertise the registered execution union
without listing implementations centrally. Built-in async and API execution
models live in `async_action_manager.py` and `api_action_manager.py`; their tags
are `async` and `api`. Tags are added to inspection responses, not database tables.
Registrations reject missing/invalid discriminator fields and conflicting tags.
Unregistered action types are rejected at workflow submission, before records
are created. Both native Python details models and MCP responses require
registered concrete action and execution classes; inheriting from a registered
class does not register its subclasses. `ActionInfoArguments` and
`ActionInfoResult` live in `workflow_data.py` beside their tool callable;
`ActionInfoResult` wraps either `ActionSummaryInfo` (default) or `ActionInfo`
(`detailed=true`), discriminated by the Boolean `detailed` field.

Curated summaries use a fourth registry. Action `getActionSummary()` returns a
registered `ActionSummary` model, not a dictionary. Compute actions inherit
`ComputeSummary`; override the method only when different curated fields are
needed. For example:

```python
from typing import Literal
from amscjobmanager.actions_base import ComputeSummary
from amscjobmanager.action_summaries import registerActionSummarySchema

@registerActionSummarySchema
class CustomComputeSummary(ComputeSummary):
    """Common compute fields plus a curated description (str)."""

    summary_type: Literal["custom_compute"] = "custom_compute"
    description: str

# Inside a registered custom compute action:
def getActionSummary(self) -> CustomComputeSummary:
    """Return common compute fields and description; take no arguments and make no API calls."""
    return CustomComputeSummary(
        **super().getActionSummary().model_dump(exclude={"summary_type"}),
        description=self.description,
    )
```

Register custom summary types before server discovery. The concrete model must
register even when inheriting an existing tag; new tags must be unique.
Workflow submission checks the summary before writing records. Summaries must be
side-effect-free and must not poll providers. Manager `getActionSummary()` wraps
the action summary and registered execution model in `ManagedActionSummary`;
WorkflowData adds identity and stage metadata in `ActionSummaryInfo`.
Both support `.model_dump()` for callers wanting a dictionary. Generic MCP
`get_action_info` advertises the complete registered summary union by default,
and the complete action-definition union for `detailed=true`. A compute listing
still selects its documented fields from the summary and execution snapshots.

All four registries use `RegisteredSchema` in `schema_registry.py`. It owns
literal-tag and duplicate checks, union adapters, JSON Schema generation, and
Pydantic validation/serialization hooks. Registration checks the proposed class
individually as well as the complete union in validation and serialization modes;
failed registration leaves the previous registry usable.

All four registries reject unregistered concrete classes during validation and
export, including subclasses that share a registered parent's tag. Known Python
instances retain their identity without revalidation; dictionary/JSON input is
validated using the registered discriminator. API-operation registration also
requires Pydantic dataclasses. All serializers retain concrete fields,
nested include/exclude filters, and Python/JSON field-serializer behavior.
The public registration decorators remain owned by their domain modules.

`ActionManager` is the abstract workflow-facing interface in `action_manager.py`.
Implementations own their database schemas and transitions. Its public methods
are `validateAction`, `startOrResumeAction`, `cancelOrResumeCancelingAction`, `hasAction`, `getMaxActionId`, `queryRecordedStatus`,
`updateStatuses`, `waitForAction`, `getLiveActions`, `getActionSummary`, `getActionDetails`, and
`stopWorkers`.
`getLiveActions` selects the LIVE group (ACTIVE and PROVIDER_HELD). EXECUTING
adds SCHEDULING and is used for execution supervision and recovery. These are
`ActionStatusGroup` members whose values are tuples of `ActionStatus` members.
`initializeActionStatusViews` creates the shared read-only SQL group and workflow
mapping views from the same definitions, including for standalone action managers.
`getMaxActionId` reports execution history, not IDs of stages that are still queued.
Internal reconciliation hooks are not part of the interface.
`getActionDetails()` returns a `ManagedActionDetails` Pydantic model containing
the full action dataclass and typed execution metadata. Asynchronous records
include identity, status, timestamps and submission diagnostics; API records
include their checkpoint and error. `ActionManager.getActionSummary()` combines
the curated action summary and recorded execution fields in a `ManagedActionSummary`
model. The two models are accessible as `.summary` and `.execution`.
Compute listings filter IDs in SQL and call `getActionSummary()` under the same
reentrant connection lock. The listing selects its documented fields, including
`rundir`, inherited as a required keyword-only field alongside `nodes`, and
excludes scripts/arguments. WorkflowData's `getActionDetails()` also
handles queued actions without manager records and is exposed as `get_action_info`
with `detailed=true`; its summary form is the default.
Keep stored remote paths unchanged rather than resolving them locally.
WorkflowData allocates all action IDs as primary keys when the workflow is enqueued and supplies the
same ID during recovery. "Resume" in `startOrResumeAction` specifically means
recovering supervision from persisted state after a worker stopped, for example
when constructing a new manager after shutdown or process failure. Normal execution needs no
repeated calls: calls for a live worker reuse it. This is not a user-facing
workflow pause/resume operation. Explicit `WorkflowData.restartWorkflow()`
resets terminal execution records through the manager interface.
`startOrResumeAction` and `cancelOrResumeCancelingAction` return `None`: they
persist intent and start or signal supervision without waiting for provider work.
`queryRecordedStatus` observes recorded state without accepting or changing a
polling interval. Configure the interval at manager construction. Forced refresh
wakes the worker and may return before the requested API poll finishes.

The base supplies shared worker startup, interruption, error handling and cleanup.
Derived managers explicitly pass execution and cancellation callables to the
worker starters; neither callable is an abstract ActionManager method.
`_startExecutionWorker(action_id, execute_action=..., complete_cancellation=...)`
starts normal execution and retains the supplied cancellation callable for its
handoff. `_startCancellationWorker(action_id, complete_cancellation=...)` starts
cancellation recovery directly. Both callables take the global action ID and
return None; they own persistence/recovery using the derived manager's schema.
`_recordWorkerFailures` stores only exhausted-loop failure lists in the base manager. Shared `_startWorker`
handles registration, failures and cleanup for either operation. When execution has
finished running with a recorded CANCELING intent, its Future completion handoff starts
cancellation on a separate worker. The handoff is serialized with new requests
and shutdown, so execution and cancellation never perform work concurrently for
one action. Recovery of CANCELING goes directly to the cancellation starter;
shutdown suppresses the handoff and preserves intent.
`AsyncActionManager._executeAction` supervises remote actions with polling/retry
delays; `APIActions._executeAction` runs its remaining sequence
directly without a periodic loop or polling interval. Remote cancellation has
its own reconciliation/retry loop in `AsyncActionManager._completeCancellation`;
API cancellation simply records CANCELED after the current operation has finished running.
Keep ordinary API calls sequential inside these hooks, and use short database
transactions through WorkflowData's shared `LockedConnection` context manager.
Use `with self.conn as conn:` for every SQL operation and fetch results before
leaving the block. It yields a normal SQLite connection; neither connections
nor cursors require SQL-method wrappers. Never hold its lock across API I/O or
user input. WorkflowData construction calls `_resumeActions` after its tables and head
view are initialized, restoring workers for current unfinished heads,
including ACTIVE actions. Workflow starting/progression does not trigger this
recovery pass. WorkflowManager is single-use; neither shutdown nor failure can be
cleared by calling start() on the same instance.

`AsyncActionManager` in `async_action_manager.py` supplies the existing compute
and transfer persistence, retries, polling, and crash recovery. `ComputeActions`
and `GlobusDataTransfers` inherit it and provide provider-specific operations.
New managers with different execution semantics can implement `ActionManager`
directly without adopting the asynchronous manager's database fields.

Actions should wrap API operations and
leave transaction, retry, and workflow decisions to the manager. The simulator
and test-only factory hooks let tests replace remote behavior without changing
the production persistence path.

## Server user interactions

`user_queries.UserQueryQueue` owns session-local pending questions, response
validation and condition waits; it uses no database or MCP dependency.
`server.runtime.ServerRuntime` owns the queue and asynchronous configuration/
manager startup. `server.runner.ManagerHTTPServer` constructs this runtime from
a manager factory. `server.tools.ManagerMCPServer` adapts backend-provided
function definitions; query models live in `user_queries`, and workflow models
live in `manager_models`. Its
`mcp_server` supports in-process SDK tests. Query tools use only the queue lock,
never the manager or SQLite lock. Runtime failure does not take down the listener.

`wfapiUserQuery` always calls the documented `api_query_user_func` hook. The
server utility installs `runtime.queries.ask` before startup and restores the
previous hook after shutdown; the default hook prompts in the terminal.
Worker threads set their own `_thread_current_worker` handle; no thread context
or ancestor shutdown signal is inherited. Action managers retain their own
registries, and authentication remains shared by credential context. Stopping an
individual caller leaves authentication pending, even if nobody still needs it.
Server shutdown explicitly calls `auth.stopAuthenticationWorkers`, alongside
closing the query queue and stopping its startup/manager workers. Late OAuth
responses are checked for shutdown before credentials are saved. Stopped workers
are replaced on later calls, so a new server can ask fresh questions.

Run `test_server_queries.py` for queue races, interruption, shared OAuth routing,
startup and shutdown tests. Run `test_mcp_queries.py` with the server extra for SDK
and real HTTP/CLI tests, including killing a queried server and recovering its
SQLite workflow with a fresh session. These use fake credentials/provider calls;
no live site is required. Query replies are omitted from diagnostic output.

## Crash hooks

`WorkflowData(..., _test_crash_at=POINT)` passes a test-only crash point to its action
managers. A matching hook raises `SimulatedCrash`; tests reopen the same database
with the hook disabled and reconcile against the simulated remote service.
Hooks inside a supervisor are captured by its Future; `waitForAction` surfaces
them to tests. `test_action_workers.py` also kills real child processes and
checks autonomous polling and restart recovery. Existing reconciliation unit
tests use the direct adapters in `test/support/action_manager_helpers.py` to exercise the
same sequential production methods with deterministic crash boundaries.

| Area | Hook names |
| --- | --- |
| Workflow submission | `workflow_head_scheduling_persisted`, `action_state_persisted_before_workflow_head_update` |
| Action submission | `action_intent_persisted`, `before_remote_submission`, `remote_submission_completed`, `remote_id_persisted`, `remote_status_obtained`, `action_state_persisted` |
| API sequences | `action_intent_persisted`, `api_operation_N_started`, `api_operation_N_completed`, `api_operation_N_checkpoint_persisted`, `api_action_completed` (N is the zero-based operation index) |
| Resource pre-check | `before_resource_status_check`, `resource_status_checked` |
| Cancellation | `workflow_head_canceling_persisted`, `action_canceling_persisted`, `remote_cancellation_completed`, `action_canceled_before_workflow_head_update` |

Do not enable these hooks in real applications. They simulate abrupt termination
at explicit boundaries and should propagate through operational error handlers.
The critical invariant is that intent is committed before the remote mutation;
resource checks occur before committing a new submission attempt.

## Documentation updates

Keep examples and guide statements aligned with actual behavior. In particular,
check backend selection before imports, path namespaces, destination argument
order, keyword-only arguments, parameter units, state transitions, and sandbox
exceptions. Run the SPOOF reference example after changing its walkthrough.
Describe capabilities and error handling that the code currently implements.

## Native workflow schemas and MCP lifecycle tools

Built-in stage/operation definitions use Pydantic dataclasses with strict field
shapes and forbidden extra keys. Keyword-only `type` discriminator fields preserve
positional Python constructors. `workflow.Workflow` is a nonempty tagged stage
list, and `workflow_adapter` validates/dumps this same representation for Python
JSON use and the MCP submission tool. APIAction has its own tagged operation
union. WriteFile serializes bytes as a Base64 object while keeping raw bytes in
Python and pickle storage. Custom Python actions remain supported by WorkflowData;
only the built-in union is accepted from JSON/MCP.

`submit_workflow` and `cancel_workflow` in `server/tools.py` use the public
WorkflowData methods under the WorkflowManager lock, with health checks before/after lock
acquisition. They return a small workflow ID/status receipt without awaiting
provider work. Cancellation always requests remote cancellation. Submission keys
are delegated to WorkflowData; tools do not maintain another deduplication store.
The generic CLI discovers these tools and prints nested union schemas in help.
Run `test_workflow_schema.py` and `test_mcp_workflows.py` for native JSON/pickle,
malformed inputs, local execution, simulated Globus work, HTTP/CLI lifecycle and
submission-key recovery tests.


## Exposing backend functions

`WorkflowData.getManagerClasses()` enumerates registered `ActionClass` values;
`getManager(action_class)` retrieves their existing instances. WorkflowData and
action managers advertise
transport-independent `FunctionDefinition` tuples through `getMCPFunctions()`
and `getAdminFunctions()`. The ActionManager base implementation returns empty tuples.

Definitions in `amscjobmanager.manager_functions` contain an external name,
description, annotated `invoke` callable, effect/repeatability hints, and admin
acknowledgment. There are no stored input/output model classes, method names,
or fixed-argument dictionaries. `inspect.signature` and `get_type_hints` infer
models from the callable's second parameter and return annotations. Keep models
at module scope when using postponed annotations. The callable accepts its owner
and a validated input instance positionally and returns its annotated output
model. Input models should derive from `FunctionArguments` to reject extra fields
and hide values in validation errors. Output models can preserve their own field
layout; no mandatory `result` wrapper is imposed. Declaration order of input
fields determines admin CLI positional ordering.

Getters define local named `_functions` for their operations. `ComputeActions`
provides wallet adapters, `WorkflowData` provides workflow and sandbox adapters,
and `UserQueryQueue` provides authentication question/response adapters. Each
callable receives its owner explicitly and must not capture the discovery-time
instance. Enable/disable adapters pass their Boolean directly to the public
method. Existing tool names, response shapes and privileges are retained.

`ServerRuntime` builds `FunctionRegistry` from WorkflowData, its action managers,
and the query provider
before publishing readiness. Duplicate names and invalid/missing model
annotations fail initialization. MCP and admin maps remain separate. At dispatch
the registry validates input, resolves the current provider, invokes once, and
validates the returned model. WorkflowData and action-manager callbacks share
one dispatch path that acquires the WorkflowManager lock, checks its health,
and resolves the current owner. Direct callers can instead supply an already-locked
WorkflowData without constructing a background manager. Query operations remain
available without WorkflowManager. Registry code contains no operation definitions,
and MCP code handles only transport/schema adaptation. Do not perform provider
calls or user waits while holding the WorkflowManager lock; existing workers handle
such work.

The admin wire format uses `AdminDiscoveryRequest`/`AdminCallRequest` and
`execute_admin_request`. Discovery has no password and returns only public
`FunctionDescription` models. The shared CLI code consumes those models rather
than transport objects. MCP clients normalize SDK tool schemas to the same
format. Required admin arguments are positional, while MCP arguments remain
flags. New manager functions need no changes to frontend parsers or dispatchers.


Workflow restart uses `ActionManager.resetActionForRestart(action_id, conn)`.
The supplied connection belongs to WorkflowData's current transaction; manager
implementations must not enter another connection context, commit, or call a
provider. The base excludes running workers and detaches finished callbacks;
`_resetActionRecordForRestart` owns storage-specific validation/removal.
Unexpected worker failure preserves execution status rather than writing FAILED;
only genuinely terminal executions are eligible for reset. There is no separate
remote-work-finished flag. Ordinary terminal failures still need no cancellation.
Compute reset removes only settled per-execution accounting and retains wallet
balances. API reset removes the cursor, replaying the whole action next time.
Automatic dependency restoration uses a savepoint to defer finishing consumers
without undoing the explicitly requested restart.


Worker orchestration failures are handled inside the existing nested `run()`
wrapper in ActionManager._startWorker. A fixed for-loop allows three failed
invocations of the supplied execution/cancellation callable. Each invocation
recovers from durable state. Both retry loops keep local lists of immutable
`WorkerFailure` records (phase, Unix timestamp, exception type/message). Every
failed attempt is logged; only exhaustion calls `_recordWorkerFailures` to append
the list to `_suspended_worker_failures[action_id]`. Backoff
waits on the thread-current worker's interrupt event, so forced provider polls
cannot bypass the delay, while cancellation and shutdown end it promptly.
Normal return discards the local list. Intermediate checkpoints do not replenish
the fixed for-loop budget. Suspension is the presence of a stored nonempty list,
not a separately tracked count. ActionExecutionDetails derives its failure count,
latest message/time and suspension flag from a snapshot of that list.

The `finished()` callback has an independent three-attempt loop for cancellation
handoff. It checks ownership/shutdown under the lifecycle lock, releases that
lock before waiting on the completed worker's stop event, and never removes a
newer replacement. A registration event keeps a fast worker from finishing
before its callback is attached: completion retries run on the worker thread,
rather than blocking the thread that starts it. A replacement or manager shutdown
signals the completed worker so its waiting callback exits promptly. A recovered
handoff discards its local errors and leaves any execution suspension intact.
An exhausted handoff appends its failures, preserving both phases when necessary.

WorkflowData starts newly eligible stages, explicitly resumes previous-session
heads, and completes missing initial handoffs. Its ordinary polling paths only
copy accepted managers' records; scheduling, provider polling, cancellation and
bounded worker recovery continue independently inside those managers. Simulated
crashes and fatal/closed storage bypass worker retries. Reconstructing a manager
forgets diagnostics and suspension, granting unfinished work a fresh budget.
Provider identities, API cursors and wallet accounting remain durable. Keep all
checkpoint/accounting writes inside ordinary shared-connection transactions.

`retryActionWorker()` removes the suspension list before starting a fresh loop for
the same execution or cancellation, restoring the list if the launch fails.
Cancellation dispatch passes `clear_suspension_at_start=True` for a new intent
or execution handoff. The worker launcher removes old failures after registering
the replacement and before letting it run. Synchronous API
cancellation also removes suspension after recording its completed transition.
There is no count-reset helper or per-checkpoint failure bookkeeping.
WorkflowData registers the universal `retry_action_worker` tool, resolving the
owning manager by global action ID; native callers use
`getManager(...).retryActionWorker(...)`. The separate metadata lock guards only
memory snapshots/updates; never acquire database or lifecycle locks while holding it.


Fatal storage failures belong to `LockedConnection`, not individual action
managers. It retains the first SQLite storage exception in its read-only `failure`
property and raises DatabaseFailed on subsequent access. Body and commit/rollback
errors are classified while holding the connection lock; constraint, programming,
unsupported-feature and SQLITE_ERROR statement-validation failures are nonfatal.
The wrapper never proxies individual SQL methods. Keep all SQL/fetching inside
its context blocks and let storage errors escape the block for classification.
If a nested context already failed storage, outer contexts cannot commit after
catching that exception.

Workers treat DatabaseFailed like shutdown and do not try to record another
worker failure. WorkflowManager.isAlive checks this shared in-memory state;
the next progression access follows its ordinary fatal path and a finally block
stops all action managers. No callback, queue, event or per-action database-failure
fallback is needed. Server availability uses the same manager health check. Fix storage and
construct a new manager to recover the last committed state; never clear failure
on an existing wrapper. Close remains available after failure.
