"""Replay-safe synchronous operations used as distinct workflow stages."""

from dataclasses import field
from abc import ABC, abstractmethod
import base64
from typing import Annotated, Literal, Union, get_args, get_origin, get_type_hints

from pydantic import BaseModel, ConfigDict, Field, StrictBool, StrictStr, TypeAdapter, field_serializer, field_validator
from pydantic_core import core_schema
from pydantic.dataclasses import dataclass, is_pydantic_dataclass
import io
from pathlib import Path
import subprocess
import tempfile

from . import api_general as api
from .actions_base import ActionDefinition, replaceWorkflowIdSubstring
from .action_info import registerActionSchema
from .globals import checkSafePath
from .local_api import localCopyFile


class APIActionStageBase(ABC):
    """An in-process, replay-safe operation in an APIAction sequence.

    Define registered Pydantic dataclasses in importable modules, with a unique
    literal type tag and pickleable fields. Workers share process globals, but
    those globals are not persisted. Return values are ignored; exceptions fail
    the action. Registration must occur before loading stored custom operations.
    """

    @abstractmethod
    def execute(self, workflow_id: int) -> None:
        """Perform work for workflow database ID workflow_id; tolerate replay."""


_api_operation_schemas: dict[str, type[APIActionStageBase]] = {}
"""Built-in and explicitly registered operation classes, indexed by literal type tag."""

_api_operation_adapter: TypeAdapter | None = None
"""Current registered operation union, shared by validation, serialization and schema generation."""


def registerAPIOperation(operation_type: type[APIActionStageBase]) -> type[APIActionStageBase]:
    """Register a Pydantic API operation class and return operation_type unchanged.

    Apply above @dataclass. operation_type must derive from APIActionStageBase
    and declare a unique literal string type tag. Its fields then participate
    in Python/JSON validation, serialization and advertised schemas. Import
    trusted custom operations before server discovery and database recovery;
    registering an operation makes it available for APIAction submission.
    """
    if not is_pydantic_dataclass(operation_type) or not issubclass(operation_type, APIActionStageBase):
        raise ValueError('API operations must be Pydantic dataclasses derived from APIActionStageBase')
    annotation = get_type_hints(operation_type).get('type')
    tags = get_args(annotation)
    if get_origin(annotation) is not Literal or len(tags) != 1 or not isinstance(tags[0], str):
        raise ValueError('API operations require a single literal string type tag')
    if tags[0] in _api_operation_schemas and _api_operation_schemas[tags[0]] is not operation_type:
        raise ValueError(f'Duplicate API operation type: {tags[0]}')

    # Publish only a valid complete union. Existing APIAction adapters consult
    # this registry at use time, so late imports before server discovery do not
    # require rebuilding workflow or request-model schemas.
    schemas = dict(_api_operation_schemas, **{tags[0]: operation_type})
    adapter = TypeAdapter(Annotated[Union[tuple(schemas.values())], Field(discriminator='type')])
    adapter.json_schema()
    global _api_operation_adapter
    _api_operation_schemas[tags[0]] = operation_type
    _api_operation_adapter = adapter
    return operation_type


class BinaryContent(BaseModel):
    """JSON representation of bytes: base64 (str) is standard padded Base64 data."""

    model_config = ConfigDict(extra='forbid', strict=True)
    base64: str = Field(description='Standard Base64-encoded binary file contents.')


@registerAPIOperation
@dataclass(config=ConfigDict(extra="forbid"))
class MakeDirectory(APIActionStageBase):
    """Ensure a directory exists; successful replay leaves it unchanged.

    machine (str) is a configured target or 'local'; path (str) is the directory
    path and supports <WORKFLOWID>. create_parents (bool) defaults to True.
    The JSON discriminator type is 'make_directory'.
    """

    machine: StrictStr
    path: StrictStr
    create_parents: StrictBool = True

    type: Literal["make_directory"] = field(default="make_directory", kw_only=True)

    def execute(self, workflow_id: int) -> None:
        """Ensure the directory for positive workflow workflow_id (int); return None."""
        path = replaceWorkflowIdSubstring(self.path, workflow_id)
        if not checkSafePath(self.machine, path):
            raise ValueError('Directory is outside the configured sandbox')
        if api.isDirectory(self.machine, path, check_exists=True):
            return
        api.remoteMkdir(self.machine, path,
                        create_parents=self.create_parents, allow_unsafe=False)


@registerAPIOperation
@dataclass(config=ConfigDict(extra="forbid"))
class WriteFile(APIActionStageBase):
    """Write complete contents, overwriting a partial destination on replay.

    machine (str) selects a target or 'local'; path (str) is the complete
    destination filename and supports <WORKFLOWID>. content (str | bytes) is stored
    verbatim, with str encoded as UTF-8. Content placeholders are not expanded.
    The target API's upload-size limit applies. JSON bytes use an object with
    a base64 string; Python callers may supply raw bytes. type is 'write_file'.
    """

    machine: StrictStr
    path: StrictStr
    content: StrictStr | bytes | BinaryContent

    type: Literal["write_file"] = field(default="write_file", kw_only=True)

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
                        io.BytesIO(content), allow_unsafe=False)


@registerAPIOperation
@dataclass(config=ConfigDict(extra="forbid"))
class UploadFile(APIActionStageBase):
    """Upload a small manager-host file, overwriting its destination on replay.

    machine (str) selects the destination target; dest_path (str) is its full
    filename, source_path (str) is a manager-host filename. Both support <WORKFLOWID>.
    The source must remain available and stable until the operation completes.
    The target API's upload-size limit applies; use a transfer stage for bulk data.
    The JSON discriminator type is 'upload_file'.
    """

    machine: StrictStr
    dest_path: StrictStr
    source_path: StrictStr

    type: Literal["upload_file"] = field(default="upload_file", kw_only=True)

    def execute(self, workflow_id: int) -> None:
        """Upload the file for positive workflow workflow_id (int); return None."""
        api.uploadSmallFile(self.machine, replaceWorkflowIdSubstring(self.dest_path, workflow_id),
                            replaceWorkflowIdSubstring(self.source_path, workflow_id),
                            allow_unsafe=False, definitely_is_file=True)


@registerAPIOperation
@dataclass(config=ConfigDict(extra="forbid"))
class DownloadFile(APIActionStageBase):
    """Download a file synchronously to a checked manager-host destination.

    machine (str) selects the source target; dest_path (str) is a local filename
    or existing directory; source_path (str) is the source filename. Both support
    <WORKFLOWID>. Replay overwrites the destination; use a separate asynchronous
    transfer stage for long-running or large transfers.
    The JSON discriminator type is 'download_file'.
    """

    machine: StrictStr
    dest_path: StrictStr
    source_path: StrictStr

    type: Literal["download_file"] = field(default="download_file", kw_only=True)

    def execute(self, workflow_id: int) -> None:
        """Download the file for positive workflow workflow_id (int); return None."""
        api.downloadFile(self.machine, replaceWorkflowIdSubstring(self.dest_path, workflow_id),
                         replaceWorkflowIdSubstring(self.source_path, workflow_id), allow_unsafe=False)


@registerAPIOperation
@dataclass(config=ConfigDict(extra="forbid"))
class CopyFile(APIActionStageBase):
    """Copy a file on the manager host using the local API's sandbox checks.

    dest_path (str) is a local filename or existing directory; source_path (str)
    is a local filename. Both support <WORKFLOWID>. Replay overwrites the destination.
    Remote or cross-machine copies belong in a separate transfer stage.
    The JSON discriminator type is 'copy_file'.
    """

    dest_path: StrictStr
    source_path: StrictStr

    type: Literal["copy_file"] = field(default="copy_file", kw_only=True)

    def execute(self, workflow_id: int) -> None:
        """Copy the file for positive workflow workflow_id (int); return None."""
        localCopyFile(replaceWorkflowIdSubstring(self.dest_path, workflow_id),
                      replaceWorkflowIdSubstring(self.source_path, workflow_id), allow_unsafe=False)


@registerAPIOperation
@dataclass(config=ConfigDict(extra="forbid"))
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

    type: Literal["run_local"] = field(default="run_local", kw_only=True)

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


class _APIOperationSchema:
    """Validate and serialize only explicitly registered Pydantic operations."""

    @classmethod
    def __get_pydantic_core_schema__(cls, source_type, handler):
        """Build registry-backed validation/serialization for an API operation.

        cls is this schema hook; source_type is the annotated operation base;
        handler is Pydantic's schema builder. Return a core schema whose hooks
        consult the current registry for both Python and JSON representations.
        """
        return core_schema.no_info_plain_validator_function(cls.validateOperation,
            serialization=core_schema.plain_serializer_function_ser_schema(cls.serializeOperation, info_arg=True))

    @classmethod
    def __get_pydantic_json_schema__(cls, schema, handler):
        """Advertise the current operation union for schema (core schema) using handler.

        cls is this hook; handler is Pydantic's JSON Schema generator. Return
        its JSON-schema dict, including nested definitions and type mappings.
        """
        return handler(_api_operation_adapter.core_schema)

    @staticmethod
    def validateOperation(value):
        """Validate value (operation instance or dict); return its registered dataclass.

        Reject unregistered concrete instances, including subclasses of built-in
        operations, so no extra fields can be silently lost through a parent.
        """
        if isinstance(value, APIActionStageBase) and type(value) not in _api_operation_schemas.values():
            raise ValueError(f'Unregistered API operation: {type(value).__name__}')
        return _api_operation_adapter.validate_python(value)

    @staticmethod
    def serializeOperation(value, info):
        """Serialize a registered operation value using Pydantic's serialization info.

        value is an operation dataclass; info supplies Python/JSON mode. Return
        its full field dict; binary serializers run only in JSON mode. Reject
        unregistered objects introduced through mutation after construction.
        """
        if type(value) not in _api_operation_schemas.values():
            raise ValueError(f'Unregistered API operation: {type(value).__name__}')
        return _api_operation_adapter.dump_python(value, mode=info.mode)


APIOperation = Annotated[APIActionStageBase, _APIOperationSchema]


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

    def getActionSummary(self) -> dict:
        """Return curated operation_count (int) and ordered operation_types (list[str]).

        Take no arguments; count operations and name their concrete classes
        without serializing contents or executing operations.
        """
        return dict(operation_count=len(self.operations),
                    operation_types=[type(operation).__name__ for operation in self.operations])
