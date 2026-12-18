"""Replay-safe synchronous operations used as distinct workflow stages."""

from dataclasses import field
from abc import ABC, abstractmethod
import base64
from typing import Annotated, Literal, dataclass_transform

from pydantic import BaseModel, ConfigDict, Field, StrictBool, StrictStr, field_serializer, field_validator
from pydantic.alias_generators import to_snake
from pydantic.dataclasses import dataclass, is_pydantic_dataclass
import io
from pathlib import Path
import subprocess
import tempfile

from . import api_general as api
from .action_summaries import ActionSummary, registerActionSummarySchema
from .actions_base import ActionDefinition, replaceWorkflowIdSubstring
from .action_info import registerActionSchema
from .schema_registry import RegisteredSchema
from .globals import checkSafePath
from .local_api import localCopyFile


class APIActionStageBase(ABC):
    """An in-process, replay-safe operation in an APIAction sequence.

    Define registered operations in importable modules with pickleable fields.
    The registration decorator supplies a unique type tag. Workers share
    process globals, which are lost on restart. Return values are ignored and
    exceptions fail the action. Register custom operations before loading them
    from storage.
    """

    @abstractmethod
    def execute(self, workflow_id: int) -> None:
        """Perform work for workflow database ID workflow_id; tolerate replay."""


_api_operation_schema = RegisteredSchema(APIActionStageBase, 'type', 'API operation')
"""Strict registered-operation union shared by validation, serialization and schema generation."""


@dataclass_transform(field_specifiers=(field, Field))
def registerAPIOperation[OperationType: APIActionStageBase](
    operation_type: type[OperationType],
) -> type[OperationType]:
    """Create and register a Pydantic dataclass for an API operation.

    operation_type is an APIActionStageBase subclass. Return the registered
    class. When applied directly, the decorator adds a keyword-only literal
    type field defaulting to the snake_case class name unless explicitly declared,
    then creates a Pydantic dataclass that rejects extra fields. An existing
    Pydantic dataclass must declare its own literal type tag and retains its
    configuration. Registered classes support Python and JSON workflow submission.
    """
    if not isinstance(operation_type, type) or not issubclass(operation_type, APIActionStageBase):
        raise ValueError('API operations must derive from APIActionStageBase')

    # Add the discriminator before Pydantic builds its dataclass fields and schema.
    if not is_pydantic_dataclass(operation_type):
        if '__dataclass_fields__' in vars(operation_type):
            raise ValueError('Apply registerAPIOperation directly or above a Pydantic dataclass')
        if 'type' not in operation_type.__annotations__:
            tag = to_snake(operation_type.__name__)
            operation_type.__annotations__['type'] = Literal[tag]
            setattr(operation_type, 'type', field(default=tag, kw_only=True))
        operation_type = dataclass(operation_type, config=ConfigDict(extra='forbid'))

    _api_operation_schema.register(operation_type)
    return operation_type


class BinaryContent(BaseModel):
    """JSON representation of bytes: base64 (str) is standard padded Base64 data."""

    model_config = ConfigDict(extra='forbid', strict=True)
    base64: str = Field(description='Standard Base64-encoded binary file contents.')


@dataclass
class MachineAPIOperation(APIActionStageBase):
    """Target machine (str) through the general API implementation api_impl (str | None)."""

    machine: StrictStr
    api_impl: StrictStr | None = field(default=None, kw_only=True)


@registerAPIOperation
class MakeDirectory(MachineAPIOperation):
    """Ensure a directory exists; successful replay leaves it unchanged.

    machine (str) is a configured target or 'local'; path (str) is the directory
    path and supports <WORKFLOWID>. create_parents (bool) defaults to True.
    The JSON discriminator type is 'make_directory'.
    """

    path: StrictStr
    create_parents: StrictBool = True

    def execute(self, workflow_id: int) -> None:
        """Ensure the directory for positive workflow workflow_id (int); return None."""
        path = replaceWorkflowIdSubstring(self.path, workflow_id)
        api_impl = api.resolveMachineImplementation(self.machine, self.api_impl)
        if api_impl != 'spoof' and not checkSafePath(self.machine, path, api_impl=api_impl):
            raise ValueError('Directory is outside the configured sandbox')
        if api.isDirectory(self.machine, path, check_exists=True, api_impl=api_impl):
            return
        api.remoteMkdir(self.machine, path,
                        create_parents=self.create_parents, allow_unsafe=False, api_impl=api_impl)


@registerAPIOperation
class WriteFile(MachineAPIOperation):
    """Write complete contents, overwriting a partial destination on replay.

    machine (str) selects a target or 'local'; path (str) is the complete
    destination filename and supports <WORKFLOWID>. content (str | bytes) is stored
    verbatim, with str encoded as UTF-8. Content placeholders are not expanded.
    The target API's upload-size limit applies. JSON bytes use an object with
    a base64 string; Python callers may supply raw bytes. type is 'write_file'.
    """

    path: StrictStr
    content: StrictStr | bytes | BinaryContent

    @field_validator('content')
    @classmethod
    def decodeBinaryContent(cls, value):
        """Convert validated BinaryContent to bytes; preserve str/bytes input.

        cls is WriteFile; value (str | bytes | BinaryContent) is file data.
        Return str or bytes. Invalid Base64 raises a validation error before
        workflow enqueueing; Python callers may continue supplying raw bytes.
        """
        if isinstance(value, BinaryContent):
            return base64.b64decode(value.base64, validate=True)
        return value

    @field_serializer('content', when_used='json', return_type=str | BinaryContent)
    def encodeBinaryContent(self, value):
        """Return JSON-safe contents, preserving the distinction between text and bytes.

        value (str | bytes) is the validated content. Return str for text or
        BinaryContent for bytes. Python-mode serialization retains raw bytes.
        """
        if isinstance(value, bytes):
            return BinaryContent(base64=base64.b64encode(value).decode('ascii'))
        return value

    def execute(self, workflow_id: int) -> None:
        """Write contents for positive workflow workflow_id (int); return None."""
        content = self.content.encode('utf-8') if isinstance(self.content, str) else self.content
        api.uploadBytes(self.machine, replaceWorkflowIdSubstring(self.path, workflow_id),
                        io.BytesIO(content), allow_unsafe=False,
                        api_impl=self.api_impl)


@registerAPIOperation
class UploadFile(MachineAPIOperation):
    """Upload a small manager-host file, overwriting its destination on replay.

    machine (str) selects the destination target; dest_path (str) is its full
    filename, source_path (str) is a manager-host filename. Both support <WORKFLOWID>.
    The source must remain available and stable until the operation completes.
    The target API's upload-size limit applies; use a transfer stage for bulk data.
    The JSON discriminator type is 'upload_file'.
    """

    dest_path: StrictStr
    source_path: StrictStr

    def execute(self, workflow_id: int) -> None:
        """Upload the file for positive workflow workflow_id (int); return None."""
        api.uploadSmallFile(self.machine, replaceWorkflowIdSubstring(self.dest_path, workflow_id),
                            replaceWorkflowIdSubstring(self.source_path, workflow_id),
                            allow_unsafe=False, definitely_is_file=True,
                            api_impl=self.api_impl)


@registerAPIOperation
class DownloadFile(MachineAPIOperation):
    """Download a file synchronously to a checked manager-host destination.

    machine (str) selects the source target; dest_path (str) is a local filename
    or existing directory; source_path (str) is the source filename. Both support
    <WORKFLOWID>. Replay overwrites the destination; use a separate asynchronous
    transfer stage for long-running or large transfers.
    The JSON discriminator type is 'download_file'.
    """

    dest_path: StrictStr
    source_path: StrictStr

    def execute(self, workflow_id: int) -> None:
        """Download the file for positive workflow workflow_id (int); return None."""
        api.downloadFile(self.machine, replaceWorkflowIdSubstring(self.dest_path, workflow_id),
                         replaceWorkflowIdSubstring(self.source_path, workflow_id), allow_unsafe=False,
                         api_impl=self.api_impl)


@registerAPIOperation
class CopyFile(APIActionStageBase):
    """Copy a file on the manager host using the local API's sandbox checks.

    dest_path (str) is a local filename or existing directory; source_path (str)
    is a local filename. Both support <WORKFLOWID>. Replay overwrites the destination.
    Remote or cross-machine copies belong in a separate transfer stage.
    The JSON discriminator type is 'copy_file'.
    """

    dest_path: StrictStr
    source_path: StrictStr

    def execute(self, workflow_id: int) -> None:
        """Copy the file for positive workflow workflow_id (int); return None."""
        localCopyFile(replaceWorkflowIdSubstring(self.dest_path, workflow_id),
                      replaceWorkflowIdSubstring(self.source_path, workflow_id), allow_unsafe=False)


@registerAPIOperation
class RunLocal(APIActionStageBase):
    """Run a short, trusted, replay-safe program on the manager host.

    executable (str) is a command name or path, arguments (list[str]) contains
    literal argv entries, and cwd (str) is an existing local working directory.
    All support <WORKFLOWID>. timeout (float) is a positive maximum duration in
    seconds, default 60. Execution uses no shell. The cwd is checked against
    local sandboxes, but the child program's writes are NOT sandboxed. Use local
    compute actions for long-running work. Programs must tolerate replay after
    success if a crash prevents the operation checkpoint from being committed.
    The JSON discriminator type is 'run_local'.
    """

    executable: StrictStr
    arguments: list[StrictStr]
    cwd: StrictStr
    timeout: Annotated[float, Field(strict=True, gt=0, allow_inf_nan=False)] = 60

    def execute(self, workflow_id: int) -> None:
        """Run for positive workflow workflow_id (int); return None on exit code zero.

        Nonzero exit raises RuntimeError with the last 4096 output bytes.
        Timeout raises subprocess.TimeoutExpired. No success checkpoint is
        recorded by this operation; the API action manager owns that transition.
        """
        import math

        if not math.isfinite(self.timeout) or self.timeout <= 0:
            raise ValueError('RunLocal timeout must be finite and positive')
        cwd = replaceWorkflowIdSubstring(self.cwd, workflow_id)
        if not checkSafePath('local', cwd):
            raise ValueError('RunLocal working directory is outside the local sandbox')
        executable = replaceWorkflowIdSubstring(self.executable, workflow_id)
        if '~' in executable:
            raise ValueError("Executable paths containing '~' are not supported")
        arguments = [replaceWorkflowIdSubstring(value, workflow_id) for value in self.arguments]
        # Capture output on disk rather than retaining an unbounded stream in memory.
        with tempfile.TemporaryFile() as output:
            result = subprocess.run([executable, *arguments], cwd=Path(cwd).resolve(),
                                    stdout=output, stderr=subprocess.STDOUT, timeout=self.timeout)
            if result.returncode:
                output.seek(0, 2)
                output.seek(max(0, output.tell() - 4096))
                reason = output.read().decode('utf-8', errors='replace')
                raise RuntimeError(f'Local command {executable!r} exited with {result.returncode}: {reason}')


APIOperation = Annotated[APIActionStageBase, _api_operation_schema]


@registerActionSummarySchema
class APIActionSummary(ActionSummary):
    """Operation count (int) and ordered concrete operation class names (list[str]).

    summary_type identifies the curated schema; operation definitions and contents are omitted.
    """

    summary_type: Literal['api'] = 'api'
    operation_count: int
    operation_types: list[str]


@registerActionSchema
@dataclass(config=ConfigDict(extra="forbid", validate_assignment=True, revalidate_instances='always'))
class APIAction(ActionDefinition):
    """An ordered sequence of synchronous, replay-safe workflow operations.

    operations (list) contains APIActionStageBase instances, defaulting to an
    empty sequence. All operations must be built-in or registered Pydantic
    dataclasses; Python and JSON use the same schemas. Indices are
    zero-based. Each operation must tolerate replay after partial execution or
    success before its checkpoint commits. Completed operations are skipped on
    recovery. Local paths and commands refer to the manager host, not a client.
    The JSON discriminator type is 'api'.
    """

    operations: list[APIOperation] = field(default_factory=list)
    type: Literal["api"] = field(default="api", kw_only=True)

    def getActionSummary(self) -> APIActionSummary:
        """Return APIActionSummary with operation_count (int) and ordered operation_types (list[str]).

        Take no arguments; count operations and name their concrete classes
        without serializing contents or executing operations.
        """
        return APIActionSummary(operation_count=len(self.operations),
                                operation_types=[type(operation).__name__ for operation in self.operations])
