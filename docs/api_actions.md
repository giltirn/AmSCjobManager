# API action stages

[Documentation home](../README.md#documentation)

`APIAction` adds short preparation and processing sequences directly to a
workflow. Each sequence is a distinct stage, rather than a callback attached to
compute submission or completion. A failed stage prevents subsequent stages
from starting.

## Build a sequence

```python
import sys

from amscjobmanager.api_actions import (
    APIAction, MakeDirectory, WriteFile, UploadFile, DownloadFile, CopyFile, RunLocal,
)
from amscjobmanager.compute_actions import ExecuteJobComputeAction

run_dir = "/tmp/amsc-api-example"
workflow = [
    APIAction([
        MakeDirectory("local", run_dir),
        WriteFile("local", f"{run_dir}/input.txt", "42\n"),
    ]),
    ExecuteJobComputeAction(
        machine="local", account="local", queue="local", time="60",
        executable=sys.executable,
        arguments=["-c", "from pathlib import Path; "
                   "Path('output.txt').write_text(Path('input.txt').read_text())"],
        rundir=run_dir, nodes=1, ranks_per_node=1, gpus_per_rank=0,
    ),
    APIAction([
        CopyFile(f"{run_dir}/result.txt", f"{run_dir}/output.txt"),
    ]),
]
```

Enqueue this list with `WorkflowData.enqueueWorkflow` under the `WorkflowManager` lock, as in
[the workflow guide](workflows.md). For remote execution, configure the target
and sandbox paths first. You can insert a `GlobusTransfer` stage between remote
compute and local processing; processing will wait until the transfer succeeds.
A transfer to the personal endpoint must target its configured staging path.
An API stage can then copy the staged result into a permitted local directory.

## Supported operations

| Operation | Inputs and effect |
| --- | --- |
| `MakeDirectory(machine, path, create_parents=True)` | Ensure a directory exists on a configured target or `local`; an existing file is an error. |
| `WriteFile(machine, path, content)` | Write complete UTF-8 text or bytes to a full filename, overwriting existing contents. Content is stored verbatim. |
| `UploadFile(machine, dest_path, source_path)` | Upload a small file from the manager host to a full destination filename. Uses the existing small-file API and its size limits. |
| `DownloadFile(machine, dest_path, source_path)` | Download a file synchronously to a local filename or existing directory. |
| `CopyFile(dest_path, source_path)` | Copy a file on the manager host into a local filename or existing directory. |
| `RunLocal(executable, arguments, cwd, timeout=60)` | Run a short local executable with literal arguments, an existing working directory and a positive finite timeout in seconds. No shell is invoked. |

Filesystem mutations use the existing sandbox checks, with no `allow_unsafe`
option. Local `/tmp` writes follow the library's existing allowance. Paths
containing `~` are rejected. Paths support `<WORKFLOWID>`, replaced by the owning
workflow's positive integer ID. `RunLocal` also expands this placeholder in its
executable and argument strings. File contents are not expanded.

All local files and processes belong to the **manager host**, not the machine
running an MCP or CLI client. Built-in operations also support workflow JSON and
MCP submission through their `type` tags.

## Application-defined Python operations

Subclass `APIActionStageBase`, apply `@registerAPIOperation`, and implement
`execute(workflow_id)`. The decorator creates a Pydantic dataclass and adds a
literal `type` field derived from the class name in snake case. For example,
define this class in an importable application module:

```python
from amscjobmanager.api_actions import APIAction, APIActionStageBase, registerAPIOperation

@registerAPIOperation
class CollectResult(APIActionStageBase):
    source_path: str
    dest_path: str

    def execute(self, workflow_id: int) -> None:
        """Replay-safe copy for workflow database ID workflow_id."""
        from amscjobmanager.api_general import downloadFile
        downloadFile("local", self.dest_path, self.source_path)

action = APIAction([CollectResult("/tmp/source.txt", "/tmp/result.txt")])
```

JSON and MCP requests identify this operation with `"type": "collect_result"`.
Tags must be unique. Declare a literal `type` field explicitly to choose a
different tag or retain a tag after renaming the class. If you need a custom
Pydantic dataclass configuration, apply `@registerAPIOperation` above
`@dataclass` and declare the literal field explicitly.

Built-ins register automatically. Python instances, dictionaries and JSON all
use the registered operation union. Unregistered operations, including subclasses
of a registered class, are rejected; ordinary non-Pydantic classes are unsupported.
The owning manager revalidates current operation lists at workflow submission,
before any workflow/action records are inserted, covering mutation after
construction. Direct manager submissions also validate new records. Details
inspection simply returns the dataclass without revalidation. Full details retain operation dataclass instances and
Pydantic advertises every registered operation's fields through MCP.

Import trusted custom operation modules before server tool discovery and before
reopening databases containing their instances. Registration enables their use
through JSON/MCP submission as well as Python. It does not load arbitrary code
from client input. Existing adapters consult the registry when validating,
serializing or generating schemas; no manual model rebuild is needed.
The registry shares its implementation and registered-class requirement with
action and execution inspection. All reject unregistered concrete classes during
validation and export. A registration whose fields cannot produce JSON Schema is rejected
without altering the existing registered operations.

`execute` runs on a worker thread in the existing interpreter, with access to
module globals. The manager ignores its return value and records exceptions as
action failures. Shared mutable state needs thread coordination. Custom Python
operations run with the application's permissions; use the existing API helpers
when sandbox-checked file operations are required.

Capture every recovery input in pickleable instance fields before enqueueing.
Do not store open files, clients, manager objects, closures, or thread state.
Keep the class importable at the same module path after restart. Module globals
are shared during execution but are not persisted; restore authentication and
manager configuration at startup. Referenced input files must remain available.

The manager snapshots the operation with its workflow and checkpoints successful
operations. An unfinished operation may run again even if its effects completed
before a crash. Make it replay-safe and save results to a stable location,
preferably by atomically replacing the output after writing a temporary file.

## Execution and recovery

`APIActions` implements the abstract `ActionManager` interface independently of
`AsyncActionManager`. Its `api_actions` table stores the action and workflow
IDs, serialized definition, status, `next_operation`, update timestamp and any
failure reason. There are no remote task IDs or submission-attempt fields.

The manager commits the action's `SCHEDULING` intent before launching its
worker. That thread runs all remaining operations sequentially, retaining
its stack across API calls and user queries. `WorkflowData` need not call it again
for execution to continue. Unfinished operations leave the cursor unchanged.
After each successful operation the worker commits `next_operation`, the zero-based
index of the next unfinished operation. A value equal to `operation_count`
means all operations have finished. SQLite enforces integer, nonnegative cursor
storage; the manager also validates it against the persisted sequence length.
The final cursor and `COMPLETED` status commit together. Empty sequences complete
immediately.

After a crash, recovery skips checkpointed operations and resumes at the cursor.
The interrupted operation must be safe to repeat: a crash may occur after its
external effects succeed but before its checkpoint commits. File operations
therefore overwrite partial destinations rather than treating existence as
completion. Local programs must tolerate partial or complete re-execution and
must not create untracked compute or transfer jobs. Their input files must remain
stable and available until the corresponding operation has completed.

Ordinary operation exceptions stop the sequence and mark the action `FAILED`.
The cursor remains at the failed operation, the reason is available through
`getActionSummary(action_id).execution.error` on the manager, and `wfmanLog` records the action/workflow IDs and operation
index. There is no automatic retry of failed stages. Status queries never execute
operations, even when a forced poll is requested.

`queryRecordedStatus` returns `(ActionStatus, None)`: these stages have no provider
status. Manager `getActionSummary` returns a `ManagedActionSummary` model:
`summary` contains `operation_count` and `operation_types`, while `execution`
contains identity/status fields, `next_operation`, `error`, and
`api_key=None`/`api_status=None`. `getActionDetails` returns a Pydantic model
with the complete `definition` and typed `execution` checkpoint/error data.
MCP `get_action_info` uses the summary by default and includes the complete
definition when `detailed=true`.

Cancellation with no live worker records `CANCELED` directly without replaying
or undoing operations. If an operation is still running, cancellation retains
`CANCELING` until the execution worker finishes or acknowledges interruption,
after which a separate cancellation worker records `CANCELED`.
Later operations are never started. Existing file effects remain; WorkflowData retains
its separate workflow-level cancellation recovery.

## Keep API stages short

API operations run on background workers and do not occupy the manager while
waiting. They are intended for short preparation and postprocessing.
**Long-running local programs should be compute actions with `machine="local"`**,
using asynchronous execution, monitoring and cancellation. Large transfers should
be separate `GlobusTransfer` stages rather than blocking uploads or downloads.

`RunLocal` is trusted program execution. Checking its working directory does not
restrict where the program can write, and the timeout does not provide a process
sandbox. It is not exposed as an MCP operation; future client access needs the
privileged-operation controls discussed for arbitrary local execution.

## Tests

Run the local operation, checkpoint recovery and mixed-workflow tests with:

```bash
python test/run_tests.py integration --pattern test_api_actions.py -v
```

They use temporary files and real local processes, and mock remote transfers.
No remote resources, authentication or MPI installation are required.
