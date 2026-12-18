# MCP server prototype

The optional server exposes workflow submission, cancellation, listing and
status through MCP Streamable HTTP. The command-line client supports traditional commands and JSON requests,
calling the same tools as an MCP agent. Pending user questions, including
configuration and authentication requests, can be listed and answered through
the same listener. Workflows can combine both compute action forms, Globus
transfers and API-operation stages. Sandbox changes use a separate optional,
password-protected local admin socket. They are not MCP tools. Unsafe API
overrides remain unavailable through the server.

## Start the server

Install the optional dependencies from the repository root:

```bash
python -m pip install -e '.[server]'
python utilities/manager_server.py manager-config.json \
    --database workflows.sqlite --port 8765 --log-file manager.log
```

`--database` is optional and defaults to `workflows.sqlite` in the current
working directory. Without `--log-file`, the default log is
`workflows.sqlite.log` alongside it. The library does not automatically create
a home directory such as `~/.amscjobmanager`; token and discovery-cache paths
are explicitly configured. Use distinct database paths for separate servers.

The listener binds to `127.0.0.1` and serves `/mcp`. Its `ServerRuntime` owns
asynchronous initialization, a user-query queue, and the eventual background
`WorkflowManager`. Initialization starts after HTTP is listening, so configuration or
authentication questions can be answered even before a manager exists. Once ready,
the manager recovers/progresses workflows in its database. Pending questions keep
the asking worker waiting while unrelated workflows continue. Run only one
manager/server against that database. Stopping closes the queue and manager
without canceling accepted remote jobs. Use `cancel_workflow` to request remote
cancellation explicitly; replying to a question delivers text to its waiting operation.

Successful HTTP startup prints an administrator notice to stdout:

```text
Server started: http://127.0.0.1:8765/mcp (PID 12345, log: /path/to/manager.log)
```

The notice is flushed immediately and appears only after the listener has bound
its socket. This confirms listener readiness, not completion of manager
initialization. Bind failures do not produce a success notice; initialization
failures are logged while the listener remains available. `Workflow manager ready`
in the log indicates successful initialization.
Graceful shutdown, including Ctrl-C and SIGTERM, prints
`Server terminating: http://127.0.0.1:8765/mcp`. Ctrl-C completes manager cleanup
and exits successfully without a KeyboardInterrupt/CancelledError traceback.
SIGKILL cannot emit a termination
notice because it does not allow Python code to run. These lifecycle notices
also use `wfmanLog` to record them in the server log. Routine requests produce
no stdout notices, and client stdout remains JSON (except explicit help).

The server assigns the existing `logging.py` hooks to an append-only log file:
`wfmanLog` carries manager/server messages, and `wfapiLog` carries API messages.
`--log-file` selects the file; without it, the default is the database filename
with `.log` appended (for example `workflows.sqlite.log`). Hooks are installed
before configuration and restored after the manager stops. This does not
redirect stdout. MCP/Uvicorn use WARNING level: routine INFO/access messages
are suppressed, while warnings/errors retain standard logging to stderr. This
prevents per-request access logs from appearing alongside a client's JSON in
the same terminal; the administrator lifecycle notices above are deliberate.
User questions always pass from `wfapiUserQuery` to `api_query_user_func`.
The server utility replaces that hook with its queue's `ask` function before
initialization and restores the previous hook on shutdown. Outside server mode,
the default hook prompts in the terminal. Worker shutdown signals prevent late
server calls from prompting after the terminal hook has been restored.

`server.runner.ManagerHTTPServer(initialize_manager, port=8765, log_path=...)`
constructs its own runtime and a generic MCP adapter. Tool definitions come from
WorkflowData, its action managers, and the user-query provider. `initialize_manager` is a no-argument
factory that configures the API and returns a new `WorkflowManager`; it runs after
listener startup. The server owns runtime startup/shutdown and emits readiness
and termination announcements.

Embedding callers install `logging.api_query_user_func = server.runtime.queries.ask`
before running and restore the previous hook after shutdown, as the utility does.
In-process SDK tests connect to `server.mcp_server` and explicitly start/stop
`server.runtime` without opening an HTTP listener. Tests cover existing Python
submissions as well as complete MCP/CLI submission and cancellation pathways.

Workflow tools require a running manager. If its background thread fails, the
manager logs the underlying exception through `wfmanLog` and releases its lock.
The listener stays available, but workflow requests return an MCP tool error
with code `manager_unavailable` instead of presenting cached records as current.
The same error applies before manager startup and after shutdown. Health is
checked before acquiring the lock and again after acquiring it, to cover a
failure while the request was waiting. Tool discovery remains available.
The server does not automatically restart a failed manager. Manager instances
are single-use; recovery requires a new manager/server using the same database.

## List machines, implementations, queues, and accounts

```bash
python utilities/manager_client.py list_machines
python utilities/manager_client.py list_machine_implementations --machine local
python utilities/manager_client.py list_machine_queues --machine perlmutter --api-impl iri
python utilities/manager_client.py list_machine_accounts --machine perlmutter
```

The same command names are available as MCP tools. `list_machines` returns
configured machine names under `result` and their general API implementations
under `implementations`. `list_machine_implementations` returns the general API
implementation names for one configured machine under `result`. For `local`, this includes `exec`
and also `mpi` when a launcher is configured. SPOOF mode reports the same
configured implementation names and simulates calls made with those names.
Use `--api-impl` for queue or account queries when the
machine has several routes. Queue results contain `name` and `description`.
The local `exec` and `mpi` implementations return empty queue and account lists.

Account results include configured names and any accounts discovered from the
provider. The first lookup for an implementation that supports discovery may
contact the provider or request authentication. Successful discovery is cached
for the server session, and machines on the same implementation share that cache.
Workflow progression waits while the lookup holds the manager lock. If it
prompts for authentication, use the [user-query commands](#answer-user-questions)
from another client request.

## List sandbox directories

The read-only MCP tool `list_sandbox_directories(machine=None)` lists registered
filesystem roots grouped by machine. The CLI discovers it automatically:

```bash
python utilities/manager_client.py list_sandbox_directories
python utilities/manager_client.py list_sandbox_directories --machine frontier
```

Omit `machine`, or pass JSON null, for all registered machines. A supplied name
is case-insensitive. The MCP structured result is `{"result": {"frontier":
["/registered/root"], "local": []}}`; the CLI puts that mapping in its usual
operation result envelope. An empty list means no registered roots for that
entry, while an empty object means no matching machine entries. Unmatched
machine names return an empty object.

Listing requires a running manager but no admin password. It reflects additions
and removals made during the session, including roots awaiting validation,
without directory probes, authentication requests, or validation-state changes.
Only registered filesystem roots are listed; implicit `/tmp` and configured
staging allowances are not added. To change registrations, use local administration.

## Local administration

Enable the independent Unix-domain admin listener when starting the server:

```bash
python utilities/manager_server.py manager-config.json --database workflows.sqlite \
    --admin-socket "$HOME/.local/run/amsc-manager/admin.sock"
Set admin password:
```

The startup prompt hides password input. `--admin-password VALUE` is also
supported, but places the literal value in the process arguments and potentially
shell history; prefer the prompt. Neither the password nor its salted verifier
is written to the configuration, database, or logs. Without `--admin-socket`,
administration is disabled. Password entry refuses an exposed stdin fallback.

Use `python utilities/manager_admin.py -h` for offline connection instructions.
The command list and detailed help are discovered from the initialized server:

```bash
python utilities/manager_admin.py ./admin.sock -h
python utilities/manager_admin.py ./admin.sock -h recharge_wallet
python utilities/manager_admin.py ./admin.sock --help add_sandbox
```

Discovery needs a socket and running server but no password. Both clients use
the same JSON-schema parser and help renderer; admin required inputs are
positional and optional inputs use flags. Global `--timeout` precedes COMMAND.
Manager-specific commands and schemas are supplied by their action managers,
rather than hard-coded in either client.

Run the admin utility on the server host, in another terminal:

```bash
python utilities/manager_admin.py "$HOME/.local/run/amsc-manager/admin.sock" \
    add_sandbox frontier /absolute/filesystem/directory

python utilities/manager_admin.py "$HOME/.local/run/amsc-manager/admin.sock" \
    remove_sandbox frontier /absolute/filesystem/directory
```

Required arguments are positional: socket, command, machine, then path.
Each execution first discovers and validates its command, then asks
`Admin password:` without echo, sends one authenticated command, prints
the result, and disconnects. It accepts no password argument, environment
variable, or password file. Each command authenticates independently: there is
no global unlock or stored client login. Successful commands exit zero; failures
exit nonzero. `--timeout SECONDS` bounds socket operations (default 120).
A timeout can leave an uncertain outcome; repeating an add/remove is idempotent.

Relative socket paths such as `./db_socket` use the current working directory,
independently for server and admin client. Paths must contain no `~`, and their
absolute form must fit within 103 encoded bytes. Normalization does not follow
symlinks. The listener creates missing parent directories with mode `0700` and
requires its immediate parent to be a nonsymlinked directory. Shared or
other-owned parent directories are allowed: the server logs and displays a
warning, and the admin client also warns on stderr. The advice is to use a
separate directory you own with mode `0700` to reduce socket replacement risk;
it is not a startup requirement. The socket itself remains mode `0600` and the
client checks its ownership and permissions. Choose a shorter path if necessary.
The server refuses existing socket paths,
including stale sockets, ordinary files and symlinks. After an unclean shutdown,
first ensure the old server is stopped, then remove its stale socket manually.
Graceful shutdown removes only the socket created by that server instance.

`add_sandbox` registers a root without directory probes or creation queries.
The first subsequent sandbox check validates outstanding roots, which can
require an ordinary API authentication or directory-creation query. Such
questions use the usual query tools; the admin password never does. API calls
and user waits run on workers without holding the manager lock or blocking MCP.
The manager must be initialized and healthy to change registrations.

Removal matches the exact registered path text, including trailing slashes.
It unregisters that root and its pending checks; it does not delete files,
remove overlapping grants, revoke `/tmp` access, or cancel running work. Already
authorized operations may finish. Later checks use the updated registrations.
Removing the last root of a known Globus collection does not make that UUID an
unrestricted destination.

Changes last for the running server session. Restarting restores sandbox roots
from the configuration; admin commands never rewrite it. These commands are
absent from MCP discovery and cannot be called using `tools/call`. The protocol
supports only the named operations, not arbitrary Python or method execution.

This route separates human credential entry from agent-facing MCP traffic. It
does not prevent an agent given the password from reproducing the protocol, nor
is it isolation against unrestricted code executing as the server's OS user.
For remote administration, SSH into the server host and run this utility there.

## Submit and cancel workflows

`submit_workflow(stages, workflow_group=None, submission_key=None)` persists an ordered,
nonempty list of built-in actions. It returns `workflow_id` (the positive database
ID) and `workflow_status` (the recorded overall status). This confirms persistence;
provider submission and execution happen on background workers. Authentication
questions can be answered through the existing query tools. Stage failures appear
in workflow status and the server log.

`submission_key` is optional. Reusing an exact string returns the original
workflow without replacing its stages or group, including after completion or
cancellation. Omit it to create new work every time. The client never retries
requests automatically; reuse the key after a timeout or lost response when the
outcome is uncertain. `workflow_group` remains an optional, nonunique label.

For example, save the following as `submission.json` and submit it with
`python utilities/manager_client.py --file submission.json`:

```json
{
  "tool": "submit_workflow",
  "arguments": {
    "submission_key": "example-run-1",
    "workflow_group": "examples",
    "stages": [
      {
        "type": "api",
        "operations": [
          {"type": "make_directory", "machine": "local", "path": "/tmp/amsc-example"},
          {"type": "write_file", "machine": "local", "path": "/tmp/amsc-example/input", "content": "hello"}
        ]
      },
      {
        "type": "execute_job",
        "machine": "local", "account": "", "queue": "", "time": "60",
        "rundir": "/tmp/amsc-example", "nodes": 1, "ranks_per_node": 1, "gpus_per_rank": 0,
        "executable": "/bin/cat", "arguments": ["input"],
        "pre_launch": "printf starting", "post_launch": "printf finished"
      }
    ]
  }
}
```

Every stage requires a `type` tag.

All stage types also accept `producer_key` and `depends_on`. Submit producers
before consumers; keys must exist in earlier submissions or earlier stages of
the current workflow. A condition is a key string or a nested infix array such
as `["prepared", "AND", ["solver_a", "OR", "solver_b"]]`. Unknown keys and
conditions requiring canceled producers return an `invalid_input` error without
enqueuing partial work. These checks are owned by WorkflowData and also apply to
direct Python submissions. See [workflow dependencies](workflows.md#connect-workflows-with-dependencies)
for readiness, repeated keys, cancellation cascades, and key lifetime.

The supported stage types are:

| Stage type | Fields in addition to `type` |
| --- | --- |
| `execute_job` | `machine`, `account`, `queue`, `time` (seconds as a string), `rundir`, `nodes`, `ranks_per_node`, `gpus_per_rank`, `executable`, `arguments`; optional `pre_launch`, `post_launch`, `exclusive` (default true). |
| `batch_script` | The same target/resource fields as `execute_job`, with `script_body` instead of executable/arguments/hooks; optional `exclusive` (default true). Batch scheduler headers are handled as described in the compute API documentation. |
| `globus_transfer` | `source_endpoint`, `source_path`, `dest_endpoint`, `dest_path`; optional `source_path_type` and `dest_path_type`, both defaulting to `globus`. Destination is a directory; `filesystem` paths require a configured endpoint mapping. |
| `api` | `operations`, an ordered list (default empty) of the operations below. |

API operations use their own `type` tags. `make_directory` takes `machine`, `path`
and optional `create_parents` (default true). `write_file` takes `machine`, `path`
and `content`. `upload_file` and `download_file` take `machine`, `dest_path` and
`source_path`; their local paths refer to the manager host. `copy_file` takes
`dest_path` and `source_path` on the manager host. `run_local` takes `executable`,
`arguments`, `cwd` and optional positive `timeout` in seconds (default 60).
Long-running local programs should be local compute actions. Operations must
be safe to replay after partial execution or a crash before their checkpoint.

`write_file.content` accepts UTF-8 text or an object such as `{"base64": "AP8="}`
for binary data. Unknown fields, unsupported stage/operation types and malformed
binary content are rejected before enqueueing the workflow. Target availability,
filesystem checks and provider-specific validation occur during stage execution.
All filesystem API operations enforce their normal sandbox checks. Shell scripts
and executables, including `run_local`, retain the operating-system permissions
of the executing user; their child-process writes are not kernel-sandboxed.

Traditional options use the same discovered schema; pass each stage as a JSON
argument after `--stages`. For larger workflows, use `--file` or stdin:

```bash
python utilities/manager_client.py submit_workflow --submission-key setup-1 \
    --stages '{"type":"api","operations":[{"type":"make_directory","machine":"local","path":"/tmp/example"}]}'
python utilities/manager_client.py submit_workflow --help
python utilities/manager_client.py cancel_workflow --workflow-id 1
```

`cancel_workflow` retains the workflow and requests cancellation of its current
compute or transfer task. Its receipt may report `CANCELING`; query
`list_workflows` until the final state is recorded. Pending workflows can become
`CANCELED` immediately. Repeated cancellation is safe, previous file effects are
retained, and there is no option to abandon a running remote task.

Python code uses the same Pydantic dataclasses and JSON schema:

```python
from amscjobmanager.workflow import workflow_adapter

# stages is an ordinary list of the existing built-in action objects.
encoded = workflow_adapter.dump_json(stages)  # bytes containing JSON
restored = workflow_adapter.validate_json(encoded)  # native action objects
schema = workflow_adapter.json_schema()
```

Existing positional Python constructors remain supported. JSON import/export
supports the built-in stage union; custom Python-derived actions remain usable
through the Python workflow API. Database persistence continues using trusted
pickle records. No arbitrary class loading or pickle input is exposed over MCP.

## Answer user questions

The queue belongs to the server runtime, not an MCP connection. A CLI process can
list questions, disconnect, and a later CLI process can answer them:

```bash
python utilities/manager_client.py list_user_queries
python utilities/manager_client.py respond_to_user_query --help
python utilities/manager_client.py respond_to_user_query \
    --session-id SERVER_SESSION_UUID --query-id 1 --response ANSWER
```

For authorization codes, prefer a request document through stdin or a private
file so the answer is not placed in process arguments or shell history:

```bash
python utilities/manager_client.py --file - < response.json
```

The document uses the session and query identifiers returned by the listing:

```json
{
  "tool": "respond_to_user_query",
  "arguments": {
    "session_id": "SERVER_SESSION_UUID",
    "query_id": 1,
    "response": "ANSWER"
  }
}
```

`list_user_queries` returns pending records containing `session_id` (UUID string),
`query_id` (positive session-local integer), `title`, `prompt`, and `created_at`
(Unix seconds). Listing does not consume questions or include previous answers.
Shared authentication can serve several workflows, so a question is not
necessarily associated with one workflow ID.

A response returns `accepted: true` in the CLI operation result. This acknowledges
one-time delivery, not successful authentication or completion of the waiting
operation. The asking worker performs token exchange and persists credentials
through the existing API code. A rejected code can produce a new query number.
Responses are not echoed, logged by the query service, or persisted in SQLite.

The session UUID changes on restart. Replies to previous sessions return
`stale_session`; answered, interrupted or unknown questions return
`query_not_pending`; a closed runtime returns `query_queue_closed`. No question or
response is recovered from the database. Instead, action recovery starts fresh
workers that ask again if needed. Disconnecting a client does not invalidate its
question. Action cancellation invalidates questions asked directly by that action's
worker; shared authentication questions can remain needed by other callers.

Query tools remain available during initialization and after manager failure.
Workflow tools return `manager_unavailable` until the manager is ready and healthy.
Shutdown closes the queue, wakes waiters and rejects late questions/replies.
Answering questions does not unlock privileged sandbox operations; those require
the separate local admin utility and its per-command password.

## Query workflows

```bash
python utilities/manager_client.py list_workflows

python utilities/manager_client.py list_workflows --workflow-id 1 --refresh

python utilities/manager_client.py list_workflows --statuses FAILED COMPLETED
# Find workflows canceled by a dependency cascade
python utilities/manager_client.py list_workflows --statuses CANCELED --cancellation-reason UnsatisfiableDependency

python utilities/manager_client.py list_workflows --no-refresh

python utilities/manager_client.py -h

python utilities/manager_client.py -h list_workflows

python utilities/manager_client.py list_workflows --help

python utilities/manager_client.py --list-tools
```

The client discovers the selected tool's input schema and generates its options;
parameter names such as `workflow_id` become `--workflow-id`. Discovery and
execution use a single MCP connection. The tool name must match the server's
advertised name, including underscores. Global options precede that name:

```bash
python utilities/manager_client.py --url http://127.0.0.1:9000/mcp --timeout 10 \
    list_workflows --statuses FAILED
```

`-h` or `--help` alone shows the main help page: the frontend's connection/input
options plus discovered command names and brief human-readable descriptions.
`-h TOOL`, `--help TOOL`, and `TOOL --help` print that command's description,
input options/types/defaults/choices, and an output field/type tree. The output
tree resolves local schema references and marks array positions as `[0..]`;
field descriptions explain database IDs, status meanings, and indexing.
Command-specific help states these invocation forms explicitly and omits
argparse's generic help-option description; help is handled by the client
frontend and is not an input to the server tool.
Both general and command-specific help require the optional server dependencies
and a reachable server, because tool names, descriptions, and schemas come from
its live response. Help discovers metadata without executing tools. Connection
failures return the usual error envelope and nonzero exit code rather than an
incomplete offline command list. Unknown tools or malformed tool options produce an
`invalid_input` JSON envelope and a nonzero exit code. Valid command responses
use the same JSON envelope as the JSON input mode below.

Option conversion follows the advertised schema:

| Parameter | Command-line input |
| --- | --- |
| Integer, number, string | `--workflow-id 1`; one value per option |
| Boolean | `--refresh` or `--no-refresh`; no value follows the flag |
| Array | `--statuses FAILED COMPLETED`; one or more values |
| Object or other complex schema | One JSON value, for example `--metadata '{"mode":"test"}'` if a future tool exposes that parameter |

Enum choices, required fields, numeric bounds, and object structure are validated
before the tool executes. Omitted options are not sent, so server defaults apply;
explicit false/zero values are preserved. Use JSON input for explicit `null`,
empty arrays, or complex argument structures that are inconvenient in a shell.

JSON input remains available for single calls and batches:

```bash
python utilities/manager_client.py --request \
    '{"tool":"list_workflows","arguments":{}}'

python utilities/manager_client.py --request \
    '{"tool":"list_workflows","arguments":{"workflow_id":1,"refresh":true}}'

python utilities/manager_client.py --request \
    '{"tool":"list_workflows","arguments":{"statuses":["FAILED","COMPLETED"]}}'

python utilities/manager_client.py --list-tools
```

Use `--url` to select an endpoint other than `http://127.0.0.1:8765/mcp`.
The client does not load manager configuration, site credentials, or databases.
Traditional commands cannot be combined with --request, --file, or --list-tools.

`list_workflows(workflow_id=None, refresh=False, statuses=None, cancellation_reason=None)` returns all recorded workflows
in ID order, including completed and canceled ones, or a one-element list for
an explicit ID. An empty database returns an empty list; an unknown explicit
ID is an error. Each record contains:

- `workflow_id`, `workflow_group`, and `workflow_status` from the public manager API.
- `workflow_stage`, `head_action_id`, `head_action_type`, `head_action_class`,
  and `head_action_status`.
- `api_status`: a recorded provider status, a submission-blocking reason such as
  `INSUFFICIENT_WALLET_BALANCE`, or `null` when unavailable.
- `last_status_change`: the recorded timestamp in Unix seconds.

`statuses` optionally selects overall workflow statuses: `PENDING`, `ACTIVE`,
`COMPLETED`, `FAILED`, `CANCELING`, or `CANCELED`. Multiple values are combined
with OR; the workflow ID and status filters are combined with AND. An existing
workflow excluded by its status returns an empty list. `null` includes every
status, and `[]` matches none. Filtering by `COMPLETED` selects finished workflows,
not workflows whose head completed an intermediate step. Refresh happens before
filtering, so newly observed failures/completions can appear immediately.

`cancellation_reason` optionally selects `User` or `UnsatisfiableDependency`,
combined with the workflow ID and status filters using AND. Omitting it or passing
`null` imposes no reason restriction, including workflows never canceled. For
example, MCP arguments `{"statuses": ["CANCELED"], "cancellation_reason":
"UnsatisfiableDependency"}` select canceled consumers of canceled producers.

Enums are returned as their string names. Serialized action definitions are
excluded. The MCP structured result wraps the list in `result`, following the
SDK's schema convention; the CLI unwraps this field into each operation's result.

`refresh=true` wakes supervisors to poll all active workflow heads without
waiting for results; responses contain currently recorded status. This applies even
when one workflow was selected. It propagates statuses to workflow records without submitting or
advancing steps. Failed polls log errors and retain cached values. Compute head
status `ACTIVE` includes provider states `new`, `queued`, and `active`, so inspect
`api_status` to distinguish queueing from execution. `workflow_status` remains
`ACTIVE` between steps; `head_action_status` can be `SCHEDULING`, `PROVIDER_HELD`,
or `COMPLETED`. A held head remains monitored and can be canceled normally.

## Inspecting workflow dependency groups

Use `list_workflow_dependency_groups(workflow_id=None)` to inspect connected
groups of workflows, or the entire group containing one selected workflow:

```bash
python utilities/manager_client.py list_workflow_dependency_groups
python utilities/manager_client.py list_workflow_dependency_groups --workflow-id 2
python utilities/manager_client.py -h list_workflow_dependency_groups
```

MCP clients pass `{}` or `{"workflow_id": 2}`. The MCP structured response is
`{"result": [[...], ...]}`; the CLI places the nested groups in the operation's
`result` field. An example group is:

```json
[
  [
    {
      "workflow_id": 1,
      "producer_keys": [{"action_id": 4, "producer_key": "ready"}],
      "dependency_conditions": [],
      "workflow_status": "COMPLETED"
    },
    {
      "workflow_id": 2,
      "producer_keys": [],
      "dependency_conditions": [{"action_id": 7, "depends_on": "ready"}],
      "workflow_status": "PENDING"
    }
  ]
]
```

The output always has two list levels, including a filtered query. Independent
workflows have singleton groups; no workflows returns `[]`. Groups are ordered
by their smallest workflow ID, with members in ID order. Metadata entries use
global action database IDs and follow stage order, preserving duplicate producer
keys and nested dependency expressions. A workflow without that metadata has an
empty corresponding list. An unknown explicit ID returns `workflow_not_found`;
malformed IDs return `invalid_input`.

The query is read-only and returns recorded status without polling. It includes
future stages and terminal history, following declared relationships in both
directions through every AND/OR alternative and every producer of a referenced
key. These are connected relationships, not a prediction of which alternative
will execute. A shared label without a consumer does not connect producers;
`workflow_group` labels do not influence grouping. See
[workflow dependencies](workflows.md#inspect-dependency-groups) for Python usage.

## Inspecting compute actions

`list_active_and_past_compute_actions` queries the compute manager's records,
including manager holds such as wallet or capacity waits, scheduling attempts,
provider-queued/running/held jobs,
and terminal history. It excludes future workflow stages that have not started
scheduling. The query reads cached state without polling providers or advancing
workflows.

```bash
python utilities/manager_client.py list_active_and_past_compute_actions
python utilities/manager_client.py list_active_and_past_compute_actions --workflow-id 1
python utilities/manager_client.py list_active_and_past_compute_actions --statuses FAILED
python utilities/manager_client.py list_active_and_past_compute_actions --action-id 42
python utilities/manager_client.py list_active_and_past_compute_actions \
    --machine frontier --api-status INSUFFICIENT_WALLET_BALANCE
python utilities/manager_client.py -h list_active_and_past_compute_actions
```

Optional filters are `action_id`, `workflow_id`, `machine`, `statuses`, and
`api_status` (CLI flags replace underscores with hyphens). Filters combine using
AND; multiple `statuses` combine using OR. Omitted or null filters impose no
restriction; `statuses=[]` matches nothing. Machine names match case-insensitively,
while API statuses match exactly, including casing. Unknown IDs or unmatched
values return an empty list.

Results are ordered by `action_id`. Each record includes independent action and
workflow database IDs, machine and compute definition class, recorded action and
API statuses, provider job identifier (`api_key`, not an authentication token),
requested nodes/walltime/account/queue, target-machine run directory (`rundir`),
manager timestamps, and submission diagnostics. Executable arguments and script contents are excluded. Detailed
field descriptions are available through generated command help.

Use `machine` and `rundir` from a failed action to locate its remote logs;
IRI compute submissions normally write `run.log` and `err.log` in that directory.
`rundir` is the stored path on the target machine, without resolving it against
the client or server host's filesystem. Every compute action inherits its required
run directory from `ComputeActionBase`. The listing obtains its fields through
the compute manager's Python `getActionSummary(action_id)` method, selecting
only its documented fields. Use `get_action_info --detailed` for complete definitions,
including scripts, arguments, launch hooks, and dependency metadata.

For the full wallet-blocked inspection and recharge procedure, see
[finding actions waiting for funds](compute_wallets.md#finding-actions-waiting-for-funds).

`list_workflows` includes `cancellation_reason`: `"User"` for explicit or observed
root cancellations, `"UnsatisfiableDependency"` for dependency cascades, or `null`
when no cancellation has been recorded. Explicit cancellation overrides a prior
dependency reason, including for an already canceled workflow. These reasons
persist through recovery. Only dependency-canceled workflows can be restored
automatically when their prerequisites become viable again.

## Restarting failed or canceled workflows

Use the existing workflow ID to retry unfinished stages:

```bash
python utilities/manager_client.py restart_workflow --workflow-id 4
python utilities/manager_client.py -h restart_workflow
```

To repair a stage, supply a JSON object mapping global action IDs to complete
replacement definitions. For example, replace unfinished API action 12:

```bash
python utilities/manager_client.py restart_workflow --workflow-id 4 \
  --replacements '{"12":{"type":"api","operations":[]}}'
```

MCP takes the same fields, for example `{"workflow_id": 4, "replacements":
{"12": {"type": "api", "operations": []}}}`. Omitting replacements or passing
null/{} retries the original definitions. Include the original `depends_on` and
`producer_key` whenever set; changing either is rejected. Completed stages are
immutable. The response is a workflow receipt with the unchanged ID and PENDING
status. Invalid or unsafe restarts return `workflow_restart_rejected`.

Restart preserves completed history and resets the unfinished suffix. API
sequences replay from operation zero; previous filesystem effects remain.
A new execution needs fresh wallet funds under the current policy, while prior
usage remains charged. Viable dependency-canceled workflows return to PENDING
transitively; explicitly User-canceled consumers do not. No provider submission
occurs inside this call. See [repair and retry](operations.md#repair-and-retry)
for worker recovery, wallet settlement and crash recovery.

## Inspecting and retrying worker recovery

Unexpected action-worker errors retain execution status rather than marking the
remote task failed. `get_action_info` includes `worker_failures`, a list of
exhausted-loop failures with `phase`, `timestamp` (Unix seconds), and `error`.
Its `worker_error`, `last_worker_failure`, `consecutive_worker_failures`, and
`worker_recovery_suspended` fields are derived from that list in both summaries
and detailed responses. A nonempty list means recovery is suspended.

Each execution or cancellation worker allows three failed invocations regardless
of committed checkpoints. Transient failures appear in logs. Explicit retry or
a successfully launched cancellation worker clears an earlier suspension.
Cancellation and shutdown interrupt retry delays. Lists live in memory for
the current manager instance and are cleared on restart.

Fatal workflow-database errors stop the whole manager instead of suspending one
action. The listener stays available but manager operations return
`manager_unavailable`. Repair storage and restart the server with the same database
so normal workflow recovery can proceed. There is no per-action diagnostic-write
fallback. See [database failures](operations.md#fatal-workflow-database-failures).

```bash
python utilities/manager_client.py list_workflow_actions --workflow-id 4
python utilities/manager_client.py get_action_info --action-id 12
python utilities/manager_client.py retry_action_worker --action-id 12
```

MCP takes `{"action_id": 12}` for `retry_action_worker`. The response uses the
same summary envelope as default `get_action_info`. The operation clears the
failure list and resumes recovery immediately, preserving provider identity,
operation cursor and wallet accounting. It returns
`worker_recovery_retry_rejected` for unknown, terminal, already-running or
otherwise ineligible actions. It does not restart the workflow or rerun checkpointed
API operations. Cancellation remains available while execution recovery is
suspended; a suspended cancellation worker uses this retry operation too.
A remote job can remain running while its supervision is suspended. See
[worker recovery](operations.md#unexpected-worker-errors-and-suspended-recovery).

## Finding a workflow's actions

Use `list_workflow_actions` to obtain every action ID and recorded status for a
workflow, including pending stages and historical compute, transfer and API actions:

```bash
python utilities/manager_client.py list_workflow_actions --workflow-id 4
```

MCP accepts `{"workflow_id": 4}`. Its result is ordered by workflow stage:

```json
{"result": [
  {"action_id": 12, "action_status": "COMPLETED"},
  {"action_id": 13, "action_status": "ACTIVE"},
  {"action_id": 14, "action_status": "PENDING"}
]}
```

Action IDs are database identifiers, not stage positions. Use these IDs with
`get_action_info` to retrieve summaries or complete definitions. An unknown
workflow returns `workflow_not_found`. Listing reads the manager's recorded
status when available, otherwise the queued status; it does not poll providers,
start workers or advance the workflow. Python callers can use
`WorkflowData.listWorkflowActions(workflow_id)`, which returns the same fields
with `ActionStatus` enum values instead of strings.

## Action summaries and complete details

Use `get_action_info` to inspect any global action ID, including a future stage
that has no execution-manager record:

```bash
python utilities/manager_client.py get_action_info --action-id 42
python utilities/manager_client.py get_action_info --action-id 42 --detailed
python utilities/manager_client.py -h get_action_info
```

The result contains `action_id`, `workflow_id`, zero-based `workflow_stage`,
`action_class`, `action_type`, `action_status`, `detailed`, and `execution`.
By default, `detailed` is false and `summary` contains curated fields selected by
its registered `summary_type`: compute target, account, queue, requested walltime
(in seconds), node count and run directory; transfer origin/destination; or API
operation count and ordered operation class names. Scripts and operation contents
are omitted from summaries.

With `--detailed` (MCP `detailed=true`), `detailed` is true and `definition`
replaces `summary`. `definition` includes every declared field of the compute, transfer or API action:
scripts, arguments, launch hooks, paths, operation contents, and dependency metadata.
Paths retain stored `<WORKFLOWID>` placeholders. Binary content is represented as
`{"base64": "..."}` in JSON. These full contents are visible to connected clients.

`execution` contains the manager's recorded provider IDs/statuses, timestamps,
submission diagnostics or API-operation checkpoint/error as applicable.
For compute jobs, `exit_code` and `exit_timestamp` contain cached terminal
details when available. The timestamp is in Unix seconds and comes from the
provider's terminal status or the local worker's observation of process exit.
For cancellation, the manager records exit details only when its pre-cancel
poll already sees a terminal job.
Its `execution_type` discriminator selects a registered manager-owned schema:
`async` for compute/transfer execution, or `api` for API sequences. It is
`null` before the action has a manager record. `api_key` means a provider job/task
ID, not an authentication token. Timestamps are Unix seconds and `next_operation`
is zero-based. The top-level action status comes from the manager when it has a
record, otherwise from the workflow's queued action. Inspection never polls a
provider or starts work. An unknown ID returns `action_not_found`.

Tool discovery advertises the registered definition variants as a discriminated
union selected by `type`, with nested built-in and registered API-operation schemas.
The execution variants are also registered and advertised directly by the same
`ActionInfo` model used by Python; there is no intermediate response subclass.
Python uses `WorkflowData.getActionSummary(action_id)` for the default form,
or `WorkflowData.getActionDetails(action_id)` for the detailed form. Summary
schemas are registered in the same way using `summary_type`. Custom action
classes and their summary types must register before submission; custom manager
execution models must also register before they can be used in responses. Python and MCP
share this contract, including for subclasses of registered classes.

## Compute wallets

Optional persistent machine wallets reserve requested node-hours before compute
submission and refund estimated unused funds after termination. Unfunded actions
remain `WAITING`, with `api_status=INSUFFICIENT_WALLET_BALANCE`, and resume when
funding permits. Wallets start disabled unless explicitly enabled; they are not
configured through JSON.

Use the read-only MCP tool or generated CLI command:

```bash
python utilities/manager_client.py list_compute_wallets
python utilities/manager_client.py list_compute_wallets --machine frontier
```

Wallet mutation is available only through the separate password-protected admin
utility on the server host:

```bash
python utilities/manager_admin.py ./admin.sock enable_wallet frontier
python utilities/manager_admin.py ./admin.sock recharge_wallet frontier 100
python utilities/manager_admin.py ./admin.sock disable_wallet frontier
```

A new enabled wallet has zero funds. Recharge is additive; a lost response does
not make it safe to repeat automatically. Wallet changes survive server restart.
See [compute wallets](compute_wallets.md) for units, returned fields, recovery,
and the limits of estimated usage.

## Manager function discovery and administration protocol

Manager-owned functions are discovered after initialization. Before that,
requests for them return `server_initializing` with the message "The server is
not fully initialized." MCP discovery continues to list the user-query provider functions and
includes that status in result metadata. User-query tools remain callable so
clients can complete authentication. The CLI reports the initialization message
rather than treating a not-yet-published manager command as an unknown name.
Clients retry discovery when needed; the server sends no pushed notifications.
Failed/stopped managers return `manager_unavailable`.

The Unix socket accepts one newline-delimited JSON request per connection.
Metadata discovery is deliberately unauthenticated:

```json
{"type": "discover"}
```

A successful response contains `success`, `code`, `message`, and `functions`.
Each function describes `name`, `description`, `input_schema`, `output_schema`,
`parameter_order`, `read_only`, `idempotent`, and an optional `destructive` hint. Schemas contain no credentials,
current balances, manager instances, or internal method names.

Execution uses a separately authenticated envelope:

```json
{
  "type": "call",
  "command": "recharge_wallet",
  "arguments": {"machine": "frontier", "node_hours": 100},
  "password": "<entered privately by the admin utility>"
}
```

The server validates the envelope, password and registered argument schema,
then resolves the current backend provider. WorkflowData and action-manager callbacks
share registry-managed locking and a health check under the WorkflowManager lock, while query
callbacks remain available independently of initialization. Success returns `success: true`, `code: "ok"`, an acknowledgment `message`, and the
operation's `result` when non-null. Failures return `success: false` with a
stable `code` and credential-free `message`. Unknown commands/arguments are
rejected before invocation. Requests remain limited to 16 KiB and responses to
1 MiB. Execution is never automatically retried; recharge remains additive.

## JSON sequences and results

Pass a request object or a nonempty array using `--request`, `--file requests.json`,
or `--file -` for standard input:

```json
[
  {"tool": "list_workflows", "arguments": {}},
  {"tool": "list_workflows", "arguments": {"workflow_id": 999}},
  {"tool": "list_workflows", "arguments": {}}
]
```

The full document's request structure is validated before connecting. Tool
arguments are validated by the server when each call executes. Calls run
sequentially over one connection, stopping at the first failure by default.
`--continue-on-error` continues after tool errors; connection/protocol failures
always stop further calls. There are no automatic retries or rollback.

The CLI parses JSON into Pydantic `ToolRequest` models before invoking the
library's `execute_requests(url, requests, ...)`. Python callers supply one
`ToolRequest` or a nonempty list of them; the executor does not accept raw
dictionaries or parse JSON. A malformed later batch entry prevents the CLI
from executing any of the batch.

For a traditional command, the frontend calls
`execute_command(url, tool_name, arguments, timeout=...)`. The library discovers
the tool, converts options into the same `ToolRequest` model, then uses the
shared execution code on the already-open connection.

For the sequence above, the response could be:

```json
{
  "success": false,
  "results": [
    {"index": 0, "tool": "list_workflows", "status": "succeeded", "result": []},
    {"index": 1, "tool": "list_workflows", "status": "failed",
     "error": {"code": "workflow_not_found", "message": "Workflow 999 does not exist"}},
    {"index": 2, "tool": "list_workflows", "status": "skipped",
     "reason": "Stopped after operation 1 failed"}
  ]
}
```

The CLI prints one JSON envelope to stdout, routes library diagnostics to stderr
using the same logging hooks without redirecting stdout, and
exits zero only if every operation succeeds. Invalid input or an initial
connection failure produces a top-level `error` and an empty `results` array.
A connection failure during a call marks its outcome unknown and skips later
operations; earlier results remain available. `--timeout` defaults to 30 seconds
for HTTP connection/read operations and each tool call.

## Test locally

From the repository root, activate your environment and install the optional
dependencies into that same interpreter:

```bash
source ~/miniconda3/bin/activate
conda activate ai
python -m pip install -e '.[server]'
python test/run_tests.py integration --pattern test_mcp_server.py -v
```

To select only the local workflow/HTTP case:

```bash
PYTHONPATH=test python -m unittest \
    integration.server.test_mcp_server.MCPSubprocessTests.test_local_workflow_status_through_json_cli -v
```

The test prints each MCP request and response to stderr. Subprocess checks also
show the full CLI command, the JSON payload (including file/stdin contents),
exit code, and any child stderr. Mocked exchanges and inputs rejected locally
are explicitly labeled, so they are not mistaken for requests sent to a server.
This diagnostic output is enabled even without `-v`; `-v` additionally displays
individual unittest names. To save it, append `2> test_mcp_server.log`.

Do not launch Uvicorn separately for this test. The test constructs
`uvicorn.Server` and invokes its `run()` method internally, then starts separate
CLI processes against its temporary endpoint. Neither a `uvicorn ...` command
nor a separately running manager server is required. For normal server use,
run `python utilities/manager_server.py ...` as shown above; that frontend starts
the SDK's HTTP server itself. Using `python -m pip` ensures dependencies are
installed for the interpreter used by the tests, rather than a potentially
different interpreter associated with a standalone `pip` or `uvicorn` executable.

Missing or incompatible MCP/Uvicorn dependencies produce a startup diagnostic
with the original import error, active Python interpreter, and an installation
command for that interpreter. Direct module execution exits with status 1 instead of
reporting an all-skipped success. Under unittest discovery, optional-dependency
skips remain, accompanied by that diagnostic. Install `.[server]` in the active
environment. Tests require permission to bind/connect to loopback
sockets and run local executables; restricted execution sandboxes may need
those permissions enabled.

The tests use the actual SDK, a temporary loopback listener in a child process,
and separate CLI subprocesses. A local `/bin/sleep 30` job is submitted through
the Python manager API alongside short successful and failing jobs; the CLI
then lists, filters, and refreshes them using both traditional and JSON commands.
Tests also cover server-discovered command summaries and detailed input/output
help through both `-h TOOL` and `TOOL -h`, schema-derived types/defaults, one-connection discovery
and execution, invalid arguments rejected before execution,
tool discovery, error/skip/continuation responses, JSON files/stdin, and input
validation. Cleanup cancels the local job and stops the test server.

`test_mcp_workflows.py` exercises submission/cancellation through the real SDK and
HTTP CLI, including both compute forms, API operations, a simulated asynchronous
Globus provider, pending/active cancellation, generated nested-schema help and
submission-key reuse after server restart. `test/unit/test_workflow_schema.py` verifies
native JSON/pickle round trips and rejects invalid schemas before execution.

`test_server_admin.py` tests the private Unix protocol, password checks, metadata discovery, framing,
permissions, connection limits, shutdown and sandbox revocation. Its integration
test starts the real server/admin utilities with pseudo-terminal password entry,
then checks real local writes through MCP before addition and after removal.
It requires local Unix/loopback socket access and the server extra for that test:

```bash
python test/run_tests.py integration --pattern test_server_admin.py -v
```
