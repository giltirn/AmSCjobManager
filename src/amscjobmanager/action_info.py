"""Registry-backed Pydantic action definitions and manager execution details."""

from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, computed_field

from .actions_base import ActionDefinition
from .action_summaries import ActionSummaryType
from .schema_registry import RegisteredSchema


class WorkerFailure(BaseModel):
    """Describe one failed attempt in an exhausted worker retry loop.

    phase identifies execution, cancellation, or completion handoff. timestamp
    is Unix time in whole seconds; error is the exception type and message.
    Records are immutable and contain no exception objects or tracebacks.
    """

    model_config = ConfigDict(frozen=True)
    phase: Literal['execution', 'cancellation', 'handoff']
    timestamp: int
    error: str


class ActionExecutionDetails(BaseModel):
    """Recorded execution identity and status, independent of the action definition.

    action_id/workflow_id are positive database IDs; action_type is the Python
    class name and action_status is an ActionStatus name. last_update uses Unix
    seconds. api_key is a provider task/job ID, never an authentication token;
    api_status is its raw state or manager reason. None means unrecorded or
    inapplicable. Managers define and register subclasses with their own fields
    and a unique literal string execution_type discriminator. Worker diagnostics
    describe the current manager instance only and reset when a new one opens.
    Execution state and provider identity remain durable.
    """

    action_id: int
    workflow_id: int
    action_type: str
    action_status: str
    last_update: int
    api_key: str | None
    api_status: str | None
    worker_failures: list[WorkerFailure] = Field(default_factory=list,
        description='Failures from exhausted retry loops, in recording order. A nonempty list marks suspended recovery. Transient failures are logged but not retained here; explicit retry or an accepted cancellation phase clears the list.')

    @computed_field(description='Last suspended-loop exception type and message, or null when no suspension is recorded.')
    @property
    def worker_error(self) -> str | None:
        """Return the last recorded failure message (str | None); take no inputs."""
        return self.worker_failures[-1].error if self.worker_failures else None

    @computed_field(description='Unix timestamp in whole seconds of the last recorded suspended-loop failure, or null.')
    @property
    def last_worker_failure(self) -> int | None:
        """Return the last suspended failure time (Unix seconds, int | None); take no inputs."""
        return self.worker_failures[-1].timestamp if self.worker_failures else None

    @computed_field(description='Number of retained failures from exhausted loops, derived from worker_failures. Includes both execution and handoff failures when both loops exhausted their budgets.')
    @property
    def consecutive_worker_failures(self) -> int:
        """Return the retained failure-list length (nonnegative int); take no inputs."""
        return len(self.worker_failures)

    @computed_field(description='True when worker_failures is nonempty: a retry loop exhausted its budget. Execution status and remote task remain unchanged; cancel or explicitly retry recovery.')
    @property
    def worker_recovery_suspended(self) -> bool:
        """Return whether a suspended-loop failure list exists (bool); take no inputs."""
        return bool(self.worker_failures)


_action_schema = RegisteredSchema(ActionDefinition, 'type', 'action')
"""Action-definition registry and Pydantic field hook, populated by action modules."""

_execution_schema = RegisteredSchema(ActionExecutionDetails, 'execution_type', 'execution')
"""Execution-details registry and Pydantic field hook, populated by manager modules."""


def registerActionSchema(action_type: type) -> type:
    """Register an action dataclass schema and return action_type (class) unchanged.

    Apply above @dataclass; require an ActionDefinition subclass with a unique
    literal string type tag. Registration is required before native submission
    or inspection; it does not add types to the MCP submission union. Import
    custom classes before server startup or database recovery.
    """
    return _action_schema.register(action_type)


def registerActionExecutionSchema(details_type: type[ActionExecutionDetails]) -> type[ActionExecutionDetails]:
    """Register a manager-owned execution model and return details_type unchanged.

    details_type is an ActionExecutionDetails subclass defined by its manager,
    with a unique literal string execution_type field. Register/import it before
    server discovery. Its complete schema and serializers are then available to
    both manager and workflow details models without central union changes.
    """
    return _execution_schema.register(details_type)


def hasActionSchema(action_type: type) -> bool:
    """Return whether action_type (concrete class) has a registered inspection schema.

    Require the exact class so an unregistered subclass cannot lose fields by
    being described as its registered parent. No state changes or imports occur.
    """
    return action_type in _action_schema.schemas.values()


class ManagedActionDetails(BaseModel):
    """Complete action dataclass and manager-owned execution model, with registered schemas."""

    definition: Annotated[ActionDefinition, _action_schema]
    execution: Annotated[ActionExecutionDetails, _execution_schema]


class ManagedActionSummary(BaseModel):
    """Registered curated summary and recorded manager execution model, without provider polls."""

    summary: ActionSummaryType
    execution: Annotated[ActionExecutionDetails, _execution_schema]


class ActionRecordInfo(BaseModel):
    """Shared recorded action identity and optional execution metadata.

    IDs are positive database keys; workflow_stage is zero-based. action_class
    selects the manager category; action_type names the concrete Python class.
    action_status is the latest recorded manager status, otherwise the queued
    status. execution is a registered manager model, or None before a manager
    record exists. Timestamps use Unix seconds. Reads do not poll providers.
    """

    action_id: int = Field(description='Positive global action database ID.')
    workflow_id: int = Field(description='Owning workflow database ID.')
    workflow_stage: int = Field(description='Zero-based action position in the workflow.')
    action_class: str = Field(description='Manager category: COMPUTE, TRANSFER or API.')
    action_type: str = Field(description='Concrete Python action class name.')
    action_status: str = Field(description='Recorded ActionStatus name; no remote poll is performed.')
    execution: Annotated[ActionExecutionDetails, _execution_schema] | None = Field(description='Registered manager-owned execution details, or null before a manager record exists. execution_type selects the concrete schema. Timestamps use Unix seconds; api_key is a provider task/job ID, never an authentication token.')


class ActionInfo(ActionRecordInfo):
    """Complete action definition and recorded identity/execution; detailed is always True."""

    detailed: Literal[True] = True
    definition: Annotated[ActionDefinition, _action_schema] = Field(description='Complete Pydantic action dataclass, including scripts, arguments and dependency metadata.')


class ActionSummaryInfo(ActionRecordInfo):
    """Curated registered summary and recorded identity/execution; detailed is always False."""

    detailed: Literal[False] = False
    summary: ActionSummaryType = Field(description='Curated action fields; summary_type selects the registered schema.')
