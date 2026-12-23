# Public API reference

[Documentation home](../README.md#documentation)

Use `from amscjobmanager import api_general as api` for machine-based dispatch.
The top-level package exports `WorkflowManager`, `WorkflowData`, and
`ActionStatus`. The interfaces below describe the current Python API; provider
support and sandbox enforcement are detailed in the linked guides.

Machine-scoped calls accept a keyword-only `api_impl` to select the
**general API implementation**, such as `iri`, `exec`, or `mpi`. Omit it
when the target has one configured implementation. When several implementations are
configured, choose one explicitly. Use `api.getMachineImplementations(machine)`
to list configured routes. `api_impl="spoof"` explicitly selects simulation for
any machine. Setting `AMSC_JOB_MANAGER_API_IMPL=SPOOF` before import routes
calls through simulation while discovery still reports configured implementations.
The IRI-specific module accepts `implementation` for provider-scoped queries
such as a lookup by `nersc`.

Compute stages and machine-targeted API operations accept the same selector.
The workflow manager stores the effective route when it accepts a submission.
On first reopen, the manager saves missing routes in existing databases.
Remote actions use IRI, and local filesystem operations use `exec`. Local
compute actions use `mpi` if they request multiple ranks per node or if
`mpi_launcher` in `local.json` is configured at reopen. Other local compute actions
use `exec`. A saved `mpi` route requires a configured launcher when used.
Globus transfer stages specify collections and paths.

Filesystem path arguments and configured paths reject `~` on all machines,
including with `allow_unsafe=True`. Supply explicit account-specific paths;
the library does not expand paths using the manager host's username.

## Setup and configuration

| Entry point | Arguments and result |
| --- | --- |
| `ManagerConfig(...)` in `manager_config_models` | Validates configuration fields; use `model_validate_json(text)` for JSON text. |
| `ManagerConfig.write_template_json(output_path="manager-config-template.json")` | Writes a starter JSON file if absent; returns its `Path`. Does not overwrite an existing file. |
| `readManagerConfigFile(filename)` in `manager_config` | Loads and validates a JSON file; returns `ManagerConfig`. |
| `setupManager(config)` in `manager_config` | Accepts a `ManagerConfig` or a JSON filename as a string or `pathlib.Path`. Initializes the selected implementation and sets default resource limits for future manager instances. Returns `None`. |
| `iri.setupWorkflowAgentFromConfig(config)` | Direct IRI setup from `ManagerConfig`. Returns a sandbox mapping. |
| `iri.setupWorkflowAgent(iri_implementations, iriapi_transfer_key_path, work_dir, globus_personal_endpoint_config=None, iri_config_cache_directory=None)` | Direct IRI setup from individual fields. `work_dir` maps machines to sandboxes. Loads `local.json` from the supplied site directory or uses the packaged default. |
| `globals.getSandboxDirs(machine=None)` | Returns a copied machine-to-path-list mapping, optionally filtered by case-insensitive machine name. Includes unvalidated roots and empty lists; an unmatched name returns `{}`. Performs no directory probes. |
| `globals.addSandboxDirs(dirs, warn_unavailable=True, *, replace=False)` | Adds machine-to-root string/list registrations without directory probes. Local and remote roots are validated on a subsequent sandbox check. Returns `None`. |
| `globals.removeSandboxDirs(dirs)` | Removes exact registered root strings and matching pending checks. Missing roots are ignored; files, overlapping roots, and `/tmp` access remain. Returns `None`. |

Import these sandbox operations from `amscjobmanager.globals`. Changes are
session-local. Running servers expose listing through MCP's
`list_sandbox_directories(machine=None)`; changes require the password-protected
[local admin utility](server.md#local-administration).

## Workflow management

| Entry point | Arguments and result |
| --- | --- |
| `WorkflowManager(filename=None, poll_freq=30, resource_limits=None)` | Creates a single-use manager and WorkflowData, immediately recovering workers for unfinished persisted actions. The workflow-progression thread starts later. |
| `manager.start()` | Starts progression in a background thread. Repeated calls while running are harmless; calls after shutdown or failure raise an error. |
| `manager.isAlive()` | Returns whether its background thread is running. |
| `with manager as workflows:` | Locks access and yields WorkflowData. Does not manage thread lifetime. |
| `manager(operation)` | Calls `operation(workflow_data)` under lock and returns its result. |
| `manager.stop(wait_until_done=True, *, close_database=False)` | Waits according to its arguments, permanently shuts down the instance, and joins the thread. Repeated shutdown is safe; recovery requires a new manager. |
| `WorkflowData.enqueueWorkflow(workflow, workflow_group=None, *, submission_key=None)` | Accepts one action or a nonempty list; returns the integer workflow ID. Delegates action validation to each owning manager before creating records, then validates dependency keys against earlier producers and rejects conditions requiring canceled producers atomically. Reusing an optional submission key returns the original ID without changing or revalidating its replacement payload. |
| `WorkflowData.workflowStatus(workflow_id)` | Returns a coarse `ActionStatus`; scheduling/intermediate completion appear as `ACTIVE`. |
| `WorkflowData.headActionStatus(workflow_id, force_poll=False, return_api_status=False)` | Returns the head `ActionStatus`, optionally paired with its provider status string; forced polling refreshes all active heads. Options are keyword-only. |
| `WorkflowData.workflowState(workflow_id)` | Returns workflow/head metadata with enum-valued workflow status, head status, head class, and `cancellation_reason` (`CancellationReason` or `None`). Action definitions and serialized blobs are excluded. |
| `WorkflowData.listWorkflows(workflow_id=None, statuses=None, *, cancellation_reason=None)` | Lists state dictionaries in ID order, optionally filtering by ID, overall `ActionStatus` value(s), and a `CancellationReason` enum. Reason combines with the other filters using AND; `None` means no reason restriction. Includes terminal workflows; an explicit unknown ID raises `ValueError`. Does not poll. |
| `WorkflowData.listWorkflowDependencyGroups(workflow_id=None)` | Returns `list[list[dict]]` of connected workflow groups, or the single complete group containing the selected ID. Records contain `workflow_id`, `workflow_status` (`ActionStatus`), and stage-ordered `producer_keys`/`dependency_conditions` entries with their global `action_id`. Includes future stages and history; follows all declared alternatives in both directions without polling or changing state. Unknown explicit IDs raise `ValueError`. See [dependency groups](workflows.md#inspect-dependency-groups). |
| `WorkflowData.restartWorkflow(workflow_id, replacements=None)` | Retry a FAILED/CANCELED workflow, optionally mapping global action IDs to replacement definitions. Preserve completed stages, IDs and dependency metadata; reset the unfinished suffix to PENDING. Revive viable dependency-canceled consumers transitively while retaining User cancellations. Returns None; makes no provider submissions. See [repair and retry](operations.md#repair-and-retry). MCP/CLI: `restart_workflow`. |
| `WorkflowData.cancelWorkflow(workflow_id)` | Marks cancellation with reason `CancellationReason.User`, retains records, and cancels executing work. Cascaded consumers use `UnsatisfiableDependency`; explicit `User` reasons are preserved. Returns `None`; may raise while leaving `CANCELING`. |
| `WorkflowData.getManager(action_class)` | Returns the existing manager for an `ActionClass` (COMPUTE, TRANSFER, or API). Call its public methods under the WorkflowManager lock; each manager owns its action state and implementation-specific operations. |
| `workflows.getManager(action_class).validateAction(action)` | Returns a validated concrete Pydantic action instance or raises a validation error. The shared implementation uses the action class's Pydantic configuration; managers may override it. No database changes or API calls occur. Workflow submission and new manager records use this operation. |
| `WorkflowData.listWorkflowActions(workflow_id)` | Returns every action in stage order as dictionaries with `action_id` (global integer ID) and `action_status` (`ActionStatus` enum). Includes future and historical stages with their status from the shared actions table. Unknown workflows raise `ValueError`. Does not poll or modify records. MCP/CLI exposes `list_workflow_actions`, returning status names as strings. |
| `WorkflowData.getActionDetails(action_id)` | Returns an `ActionInfo` Pydantic model with the concrete action dataclass in `definition`, identity/status/stage metadata, and typed manager-owned `execution` details (or `None` before registration). Works for future, executing and historical stages. Uses a global action ID; unknown IDs raise `ValueError`. Reads recorded state without polling. MCP/CLI exposes this as `get_action_info` with `detailed=true` (CLI `--detailed`). |
| `workflows.getManager(action_class).getLiveActions()` | Returns info dictionaries for ACTIVE or PROVIDER_HELD actions of the selected `ActionClass`. Entries include workflow ID, remote `api_key`, and raw `api_status`. `ActionClass.API` returns an empty list because unfinished API sequences retain `SCHEDULING`. |
| `workflows.getManager(action_class).retryActionWorker(action_id)` | Resume recovery after unexpected worker errors, including suspended recovery. Clears the suspended failure list and starts the existing execution/cancellation path without resetting provider identity, API cursor or wallet accounting. Rejects running/terminal actions and stopped managers. MCP/CLI: `retry_action_worker`. |
| `workflows.getManager(action_class).getActionDetails(action_id)` | Returns `ManagedActionDetails`, a Pydantic model containing the complete action dataclass in `definition` and its manager-owned `execution` record, without polling. Unknown IDs raise `ValueError`. |
| `WorkflowData.getActionSummary(action_id)` / `workflows.getManager(action_class).getActionSummary(action_id)` | Returns a Pydantic `ActionSummaryInfo` or `ManagedActionSummary` with a registered `summary` model and recorded `execution` model. WorkflowData also includes workflow/stage/status metadata. MCP `get_action_info` returns the workflow summary by default. |
| `WorkflowData.countWorkflowsWithStatus(statuses)` | Accepts one `ActionStatus` or a list; counts matching persisted overall workflow statuses, including terminal workflows. Submission and intermediate action completion belong to ACTIVE workflows. |
| `WorkflowData.startWorkflows(workflow_ids)` | Records start intents for selected eligible workflows, respecting dependencies and resource admission limits. |
| `WorkflowData.progress(force_poll=False)` | Reads recorded action states, advances completed stages, and releases dependency-ready heads for resource admission. Calls each action manager to admit released work and dispatch workers. Forced polling requests an early worker poll without waiting or changing its interval. Failed polls are logged and deferred per action while other workflows progress. Used by WorkflowManager or an application driving WorkflowData manually. |

When a manager thread runs, call these WorkflowData operations through its lock.
See [operations](operations.md) for status semantics and recovery limits.

Compute `listActiveAndPastComputeActions(ComputeActionFilter(...))` selects
matching action IDs and obtains typed summaries through `getActionSummary()`,
returning a `ComputeActionListing`. MCP/CLI exposes that listing, including
`rundir`, while excluding scripts and arguments. Every compute action inherits
its required run directory from `ComputeActionBase`.

Action objects separate `getActionSummary()` (a registered Pydantic model) from
`getActionDetails()` (the concrete Pydantic dataclass). Compute summaries contain
machine, account, queue, walltime in seconds, nodes, and rundir. Transfer summaries
contain origin/destination endpoint:path strings; API summaries contain the operation
count and ordered operation class names. The `summary_type` field selects the schema.
Complete details include all declared fields and nested operations.

MCP/CLI `get_action_info` returns a summary by default; set `detailed=true`
(CLI `--detailed`) to return the complete definition. Both forms include the same
recorded identity, status and execution metadata without polling providers.
WorkflowData returns `ActionSummaryInfo` or `ActionInfo`; action managers return
`ManagedActionSummary` or `ManagedActionDetails`. The summary forms contain
`summary`, the detailed forms `definition`, and both contain `execution`.
WorkflowData results also include `detailed` (false or true).
Execution metadata includes `worker_failures`: immutable failure records exposed
as a list snapshot. Each record contains `phase` (`execution` or `cancellation`),
`timestamp` (Unix seconds), and `error` (exception type and message).
`worker_error`/`last_worker_failure` are derived from the final record (or None),
`consecutive_worker_failures` is the list length, and
`worker_recovery_suspended` is true when the list is nonempty. Only exhausted
retry loops are retained. Transient failures appear in logs. Explicit retry or
a successful cancellation worker launch clears the previous list. The lists
live in memory and a new manager recovers durable execution state with a fresh
retry budget.
Unexpected worker errors preserve execution status; they do not make a workflow
eligible for `restartWorkflow`. Fatal shared-storage errors raise `DatabaseFailed`
and make the manager unavailable; inspect `workflows.conn.failure` for the first
SQLite cause without accessing failed storage, then fix storage and reopen.

Use `.model_dump()` or `.model_dump_json()` on summary and manager/workflow
response models. For example, `workflows.getActionSummary(action_id).summary.rundir`
reads a compute run directory, and `.execution.api_status` reads recorded provider
state when execution is not None. For a direct action dataclass, use
`TypeAdapter(type(action)).dump_python(action.getActionDetails())` or `dump_json()`.
Nested binary content remains bytes in Python mode and becomes a Base64 object
in JSON mode.

Action definitions, summaries and execution fields advertise registered schemas.
Register custom summary models with `registerActionSummarySchema` from
`amscjobmanager.action_summaries`. Manager modules register execution models with
`registerActionExecutionSchema`; their `execution_type` is `async` for compute/transfers
or `api` for API sequences. Unregistered concrete action or summary types are
rejected before workflow submission is persisted. See [development](development.md)
for extension examples.

## Action constructors

Import compute actions from `amscjobmanager.compute_actions`:

```python
ExecuteJobComputeAction(
    machine, account, queue, time,
    executable, arguments, ranks_per_node, gpus_per_rank,
    pre_launch=None, post_launch=None, exclusive=True, *, nodes, rundir,
)

ExecuteBatchScriptComputeAction(
    machine, account, queue, time,
    script_body, ranks_per_node, gpus_per_rank, exclusive=True, *, nodes, rundir,
)
```

`nodes` and `rundir` are required keyword-only arguments inherited from
`ComputeActionBase`. `rundir` is a target-machine path and retains stored
`<WORKFLOWID>` placeholders until execution.

Import transfers from `amscjobmanager.globus_transfer_action`:

```python
GlobusTransfer(
    dest_endpoint, dest_path, source_endpoint, source_path,
    source_path_type="globus", dest_path_type="globus", api_impl="globus",
)
```

Prefer keyword arguments. These dataclasses are descriptions, not submitted
jobs. `initiateAction(workflow_id, name=None)` returns the remote ID when called by
AsyncActionManager; exceptions are handled by its submission policy.
`queryResourceStatus()` returns `True`, `False`, or `None` for no available
signal. See [workflows](workflows.md) for parameter meanings.

## Resource queries

| Function | Result and notes |
| --- | --- |
| `api.getKnownMachines()` | List of machine names available through configured providers, plus `local`. |
| `api.queryMachineStatus(machine, rtype="compute")` | Boolean for `current_status == "up"`; local is `True`. Storage selection can require a path unavailable in this convenience signature; use resource discovery/`getResource` when necessary. |
| `api.getMachineQueues(machine)` | Configured `(name, description)` pairs, or an empty list for `local`. Discovery leaves queue definitions to the configuration. |
| `api.getUserAccountProjects(machine, *, api_impl=None)` | Configured account/project names plus unique discovered names, merged in memory. Returns an empty list for `local`. Without discovery or configured names for a remote target, raises configuration guidance. |
| `api.getProjectAllocation(machine, project_name, *, api_impl=None)` | List of allocation dictionaries returned for a discovered project ID. Fields depend on the provider; configured account names alone cannot supply this query. Local allocation queries are unsupported. |
| `api.getUsername(machine, *, api_impl=None)` | Username for the selected machine and backend. `machine="local"` runs `whoami`; remote IRI needs API v2. |
| `globus.listSpecialGlobusEndpoints()` | Configured endpoint tags. |

Import `iri` from `amscjobmanager.api_implementations` for provider-specific
operations. Its `getUsername`, `getUserAccountProjects`, and
`getProjectAllocation` also accept `implementation=` for provider-scoped calls.
It exports `getResources(...)`,
`getResource(resource_id, *, machine=None, implementation=None)`,
`getResourceID(machine, rtype="compute", path=None)`, `getMountedFilesystems(machine)`,
and `getStorageResourcePaths(machine)`. See their source in
[`resources.py`](../src/amscjobmanager/api_implementations/iri/resources.py) and
[`filesystem.py`](../src/amscjobmanager/api_implementations/iri/filesystem.py) for filter and
provider/version constraints. They are not a uniform SPOOF interface.

## Filesystem operations

All remote paths should be absolute. Local file arguments refer to the manager
host. A successful mutation's incidental return value is not a portable success
code; use exceptions and follow-up queries as appropriate.

| Function | Result and notes |
| --- | --- |
| `api.remoteLs(machine, path)` | List of filenames returned by the provider; locally, sorted absolute child paths including hidden entries. |
| `api.remoteMkdir(machine, path, create_parents=True, allow_unsafe=False)` | Creates a directory; checks supported destination paths. |
| `api.remoteChmod(machine, path, mode, allow_unsafe=False)` | Changes permissions; mode is a string such as `"700"`. |
| `api.pathStat(machine, remote_path, dereference=True, *, raw=False)` | Shared metadata dictionary; `raw=True` returns native stat text and raises `NotImplementedError` for a Globus fallback. Globus cannot supply link metadata with `dereference=False`. SPOOF returns illustrative metadata or text. |
| `api.pathType(machine, remote_path)` | File-description string, using `file` locally. Globus fallback identifies basic types without inspecting contents. |
| `api.pathExists(machine, remote_path)` | Boolean derived from path-type output; subject to provider/SPOOF limitations. |
| `api.isDirectory(machine, remote_path, *, check_exists=False)` | A trailing slash indicates a directory without a query by default. Set `check_exists=True` to verify it exists as a directory. Local checks inspect the filesystem and follow symlinks; remote checks use path-type API output. Local copy/download helpers enable this option for destination checks. |
| `api.uploadBytes(machine, remote_path, content, allow_unsafe=False)` | Uploads `io.BytesIO` contents to a destination file. |
| `api.uploadSmallFile(machine, remote_path, local_path, allow_unsafe=False, definitely_is_file=False)` | Reads a local file and uploads it; remote directory paths append the local filename. |
| `api.downloadFileContents(machine, remote_path)` | Text/base64 string, according to provider behavior. Locally, UTF-8 plaintext for text/empty files and base64 for other contents. |
| `api.downloadFile(machine, local_path_out, remote_path_in, *, allow_unsafe=False)` | Writes and returns the resolved local filename; an existing destination directory receives the source filename. Checks local sandbox or `/tmp` destinations unless explicitly overridden. A Globus fallback also permits its configured staging root. |

`pathStat` returns `type` (`file`, `dir`, `link`, `chr`, `blk`, `pipe`, or
`other`), `size` in bytes, `permissions` as an octal string, `user`, `group`,
and `last_modified` as an ISO 8601 UTC timestamp. Optional values unavailable
from Globus are `None`. Native normalization reads standard English GNU stat
output; an unrecognized format raises `ValueError` with `raw=True` available for
inspection. Globus stat follows valid symlinks; requesting the link's own
metadata raises `NotImplementedError`. Native and local calls support both
dereference modes.

The IRI module also exports `remoteLsGlobus(machine, remote_path)`,
`pathStatGlobus(machine, remote_path, dereference=True)`,
`pathTypeGlobus(machine, remote_path)`, and
`remoteMkdirGlobus(machine, remote_path, create_parents=True, allow_unsafe=False)`.
These take machine filesystem paths and translate them through configured
collection mappings. Metadata and directory calls require transfer credentials,
but no personal endpoint or staging directory. Directory creation validates
every missing ancestor against the sandbox before creating any directories,
unless explicitly overridden. Listing includes hidden entries; stat/list/mkdir
are foreground Globus operations. Listing directories over Globus's 100,000-entry
limit raises a service error rather than returning a complete list.

See [sandboxing](sandboxing.md) and [implementations](implementations.md) before
assuming equivalent checks or local dispatch for these functions.

## Transfers and direct compute control

```python
from amscjobmanager import globus

globus.globusCopy(
    dest_endpoint, dest_path, source_endpoint, source_path,
    allow_unsafe=False, block_until_complete=False, label=None,
    source_path_type="globus", dest_path_type="globus", api_impl="globus",
)

globus.uploadFileGlobus(
    machine, remote_path, local_filesystem_path,
    remote_path_type="filesystem", remote_endpoint=None, api_impl="globus",
)

globus.downloadFileGlobus(
    machine, local_filesystem_path, remote_path,
    remote_path_type="filesystem", remote_endpoint=None, allow_unsafe=False,
    api_impl="globus",
)
```

The last two functions require their optional arguments as keywords.
`globusCopy()` returns a task ID; `uploadFileGlobus()` blocks and returns a task
ID; `downloadFileGlobus()` blocks and returns a local filename.
Its local destination must be in a sandbox, `/tmp`, or configured staging unless
`allow_unsafe=True` authorizes another final output path. Temporary staging
remains confined to the configured staging root. Specify the transfer route when
both `globus` and `iri` are configured. See [transfer credentials](transfers.md#transfer-routes-and-credentials).

| Function | Result and notes |
| --- | --- |
| `globus.globusTransferStatus(transfer_id, api_impl=...)` | Raw transfer status such as `ACTIVE`, `INACTIVE`, `SUCCEEDED`, or `FAILED`. |
| `globus.findGlobusTransferByLabel(label, api_impl=...)` | Unique matching ID or `None`; raises on multiple matches. The plural-named alias has the same single-result behavior. |
| `globus.cancelGlobusTransfer(transfer_id, api_impl=...)` | Sends a cancellation request; errors propagate. |
| `api.executeJob(...)` | Direct counterpart of the executable action, with `job_run_dir` instead of `rundir` and an optional `name`. Also accepts `allow_unsafe=False`. Returns a remote job ID. |
| `api.executeBatchJobCompat(...)` | Direct counterpart of the script action with `job_run_dir`, optional `name`, and `allow_unsafe=False`. Returns a remote job ID. |
| `api.getJobState(machine, jobid)` | Dictionary with `state` such as `queued`, `active`, or `completed`. Terminal jobs also include `exit_code` (integer) and `exit_timestamp` (Unix seconds) when available. |
| `api.findJobByName(machine, name, submitted_at=None)` | Matching remote ID or `None`. Pass `submitted_at` as a keyword in Unix seconds to anchor Slurm's accounting search. Without it, Slurm checks live jobs and the preceding day of accounting history. |
| `api.cancelJob(machine, jobid)` | Sends a remote compute cancellation request. Locally, prevents launch or terminates the job's process group and waits before recording `canceled`; repeated cancellation preserves terminal statuses. Returns `None`. |

Direct submissions are not added to WorkflowData. Use actions when the manager
should own ordering, monitoring, and cancellation. See [transfers](transfers.md)
for namespaces and staging.

On Perlmutter, `gpus_per_rank=0` selects a CPU request and requires an account
without a trailing `_g`; the IRI GPU resource field is omitted. Positive GPU
counts accept accounts with or without `_g`, appending the suffix internally
when missing. Account discovery returns the original names without adding it.
This policy is supplied by the machine's
[`prepare_compute_arguments` snippet](configuration.md#machine-specific-compute-argument-preparation)
and applies to both IRI submission functions before sandbox checks and submission.

## Local write primitives

`amscjobmanager.local_api` provides `localMkdir(path, create_parents=True,
allow_unsafe=False)`, `writeBytes(path, content, allow_unsafe=False)`, and
`localCopyFile(path_to, path_from, allow_unsafe=False)`. Each checks its resolved
output against local sandbox roots or `/tmp`. Copies expand directory
destinations to the final source filename before checking, including symlinks.
`allow_unsafe=True` explicitly bypasses the destination restriction.

`executeJobScript(script_body, job_run_dir, allow_unsafe=False, name=None)` checks
the run directory, wrapper, and log before recording the job or starting its
worker. Its commands still run with the user's OS permissions.

`local_api.executeJob(executable, arguments, job_run_dir, allow_unsafe=False,
name=None, *, ranks=1, pre_launch=None, post_launch=None)` uses the same output checks
and asynchronous runner. It returns a local job ID, preserves literal executable
arguments, and supports Bash pre/post hooks. Pre-launch failure stops the job;
post-launch runs only after the executable succeeds. Failure in any stage marks
the job failed. With `mpi_launcher` in `local.json` configured, it invokes that executable
with `-n ranks` before the application command. Without a launcher, ranks must
equal one. Ranks must always be positive integers. `api.executeJob("local", ...)`
requires `nodes=1` and forwards `ranks_per_node` as this total. Both entry points
support local cancellation.
