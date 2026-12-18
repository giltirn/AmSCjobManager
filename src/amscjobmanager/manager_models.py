"""Transport-independent input/output models for workflow operations."""

from typing import Annotated, Literal
from pydantic import BaseModel, Field, StrictBool, StrictStr

from .manager_functions import ConfiguredMachineArguments, FunctionArguments
from .actions_base import DependencyCondition
from .workflow import CancellationReason, Workflow, WorkflowStage


class SubmitWorkflowArguments(FunctionArguments):
    """Ordered stages (Workflow), optional group label and exact submission retry key."""

    stages: Workflow = Field(description='Ordered nonempty list of execute_job, batch_script, globus_transfer or api stages, with type tags.')
    workflow_group: StrictStr | None = Field(default=None, description='Optional nonunique campaign/group label.')
    submission_key: StrictStr | None = Field(default=None, description='Optional exact-string idempotency key; reuse after an uncertain response to retrieve the original workflow.')


class WorkflowIdArguments(FunctionArguments):
    """workflow_id (positive strict int) is a workflow database ID, not an action/stage/provider ID."""

    workflow_id: int = Field(gt=0, strict=True, description='Positive workflow database ID, not a stage index or provider ID.')


class RestartWorkflowArguments(WorkflowIdArguments):
    """Restart workflow_id (positive int) with optional action-ID replacements.

    replacements maps positive global action IDs to supported stage definitions;
    JSON uses decimal object keys. None/{} retains the existing definitions.
    Completed stages and dependency/producer metadata cannot change.
    """

    replacements: dict[Annotated[int, Field(strict=False, gt=0)], WorkflowStage] | None = Field(
        default=None, description='Optional object mapping global action IDs (decimal JSON keys) to replacement action definitions. Preserve depends_on/producer_key exactly. Only unfinished actions can be replaced; omit to retry original definitions.')


class ListWorkflowArguments(FunctionArguments):
    """Filter recorded workflows by ID, overall status and cancellation reason.

    workflow_id (int | None) selects one row; refresh (bool) requests earlier
    polling without waiting. statuses (list[str] | None) uses OR for its uppercase
    workflow states; None means all and [] means none. cancellation_reason
    (CancellationReason | None) selects one origin, or all when None. All filters
    combine with AND.
    """

    workflow_id: int | None = Field(default=None, gt=0, strict=True, description='Optional positive workflow database ID; omit for all workflows.')
    refresh: StrictBool = Field(default=False, description='Wake supervisors to poll active workflow heads before filtering; return recorded state without waiting or advancing stages.')
    statuses: list[Literal['PENDING', 'ACTIVE', 'COMPLETED', 'FAILED', 'CANCELING', 'CANCELED']] | None = Field(default=None, description='Filter overall workflow statuses using OR. COMPLETED selects fully finished workflows. Omit for all; [] matches none.')
    # JSON requests supply enum strings despite the strict argument-model default.
    cancellation_reason: Annotated[CancellationReason, Field(strict=False)] | None = Field(default=None, description='Filter by recorded cancellation reason: User or UnsatisfiableDependency. Omit or null for all reasons. Combines with workflow ID and status filters using AND.')


class WorkflowDependencyFilter(FunctionArguments):
    """workflow_id (positive int | None) selects its connected group; None includes all groups."""

    workflow_id: int | None = Field(default=None, gt=0, strict=True, description='Optional positive workflow database ID; return only its complete dependency group. Omit for all groups; an unknown ID is an error.')


class WorkflowProducerSummary(BaseModel):
    """action_id (positive int) identifies the action publishing producer_key (str)."""

    action_id: int = Field(description='Positive global action database ID, not a workflow ID or stage index.')
    producer_key: str = Field(description='Producer label published by this action; repeated labels retain separate action entries.')


class WorkflowConditionSummary(BaseModel):
    """action_id (positive int) identifies the action requiring depends_on (str | nested list)."""

    action_id: int = Field(description='Positive global action database ID, not a workflow ID or stage index.')
    depends_on: DependencyCondition = Field(description='Declared dependency key or nested AND/OR expression, preserved without evaluation.')


class WorkflowDependencySummary(BaseModel):
    """One workflow's declared dependency metadata and recorded overall status.

    workflow_id (positive int) is its database ID. producer_keys
    (list[WorkflowProducerSummary]) and dependency_conditions
    (list[WorkflowConditionSummary]) include only actions with those fields set,
    ordered by workflow stage, including future and historical actions.
    workflow_status (str) is the recorded overall ActionStatus name.
    """

    workflow_id: int = Field(description='Positive workflow database ID, independent of action IDs.')
    producer_keys: list[WorkflowProducerSummary] = Field(description='Producer entries ordered by workflow stage, each containing action_id and producer_key; [] if none.')
    dependency_conditions: list[WorkflowConditionSummary] = Field(description='Dependency entries ordered by workflow stage, each containing action_id and depends_on; [] if none. Nested conditions and repeated entries are preserved.')
    workflow_status: Literal['PENDING', 'ACTIVE', 'COMPLETED', 'FAILED', 'CANCELING', 'CANCELED'] = Field(description='Recorded overall workflow status; relationships remain present after completion, failure, or cancellation.')


class WorkflowDependencyListing(BaseModel):
    """result (list[list[WorkflowDependencySummary]]) contains connected workflow groups.

    Each group is ordered by workflow_id; groups are ordered by their smallest ID.
    Independent workflows form singleton groups. An ID filter retains one outer
    group rather than changing the response shape. Empty storage returns [].
    """

    result: list[list[WorkflowDependencySummary]] = Field(description='Connected groups of workflow records, following declared references in both directions through all producer alternatives. Sorted within groups by workflow_id, and between groups by minimum ID; singleton groups include independent workflows.')


class MachineFilter(FunctionArguments):
    """machine (str | None) filters case-insensitively; None includes all recorded entries."""

    machine: StrictStr | None = Field(default=None, description='Optional case-insensitive machine filter; omit for all machines.')


class MachineListing(BaseModel):
    """result (list[str]) lists configured machine names, including local."""

    result: list[str] = Field(description='Configured machine names, including local.')
    implementations: dict[str, list[str]] = Field(description='Available general API implementation names by machine.')


class MachineImplementationListing(BaseModel):
    """Return result (list[str]) containing general API implementation names for one machine."""

    result: list[str] = Field(description='Available general API implementation names for the selected machine.')


class MachineRouteArguments(FunctionArguments):
    """machine selects a target and api_impl optionally selects its general API implementation."""

    machine: StrictStr = Field(min_length=1, description='Machine name, case-insensitive.')
    api_impl: StrictStr | None = Field(default=None, description='General API implementation name. Required when several are configured.')


class MachineQueue(BaseModel):
    """name (str) identifies a scheduler queue; description (str) is its configured description."""

    name: str
    description: str


class MachineQueueListing(BaseModel):
    """result (list[MachineQueue]) holds configured queues in configuration order."""

    result: list[MachineQueue] = Field(description='Configured queues and descriptions; empty for local.')


class MachineAccountListing(BaseModel):
    """result (list[str]) holds configured account names followed by discovered names."""

    result: list[str] = Field(description='Account or project names available for the selected machine; empty for local.')


class SandboxArguments(ConfiguredMachineArguments):
    """Configured machine (str) and exact path (nonempty str) identify a sandbox registration."""

    path: StrictStr = Field(min_length=1, description='Sandbox root; removal matches the registered path text exactly.')


class WorkflowSummary(BaseModel):
    """Public JSON workflow record, constructed from manager API results.

    Fields:
        workflow_id (int): Positive database ID, not the response-list index.
        workflow_group (str | None): Optional group supplied at submission.
        workflow_status (str): Overall ActionStatus name. ACTIVE includes
            scheduling and completed intermediate steps; COMPLETED means done.
        cancellation_reason (CancellationReason | None): Recorded cancellation
            origin; User overrides UnsatisfiableDependency, None before cancellation.
        workflow_stage (int): Zero-based action position, -1 before starting,
            or the action count after full completion.
        head_action_id (int | None): Positive action ID, assigned at enqueue
            independently of the workflow ID; None after full completion.
        head_action_type (str | None): Action class name, or 'NoneType' after
            normal completion. Nullable to represent unset stored fields.
        head_action_class (str): ActionClass name: COMPUTE, TRANSFER, API, or NONE.
        head_action_status (str): Exact head ActionStatus name, including
            SCHEDULING, PROVIDER_HELD, and intermediate COMPLETED states.
        api_status (str | None): Provider status such as 'queued' or 'ACTIVE', or a manager-side
            submission reason such as 'INSUFFICIENT_WALLET_BALANCE',
            preserving provider casing; None if no head status is recorded.
            This is not the complete API response body.
        last_status_change (int | None): Recorded Unix timestamp in whole
            seconds, not necessarily the most recent poll time.
    """

    workflow_id: int = Field(description='Positive workflow database ID, not a response-list index.')
    workflow_group: str | None = Field(description='Optional group supplied when the workflow was enqueued.')
    cancellation_reason: CancellationReason | None = Field(description='User for explicit or observed root cancellation; UnsatisfiableDependency for a dependency cascade; null when no cancellation was recorded. Explicit User takes precedence.')
    workflow_status: str = Field(description='Overall status. COMPLETED means every step finished; ACTIVE includes provider-queued work and intermediate completion; dependency waits are PENDING.')
    workflow_stage: int = Field(description='Zero-based action position; -1 before starting, or the action count after full completion.')
    head_action_id: int | None = Field(description='Current positive action ID, assigned at enqueue and independent of workflow ID; null after full workflow completion.')
    head_action_type: str | None = Field(description='Head action class name; NoneType after normal workflow completion.')
    head_action_class: str = Field(description='Action category: COMPUTE, TRANSFER, API, or NONE.')
    head_action_status: str = Field(description='Exact head status, including SCHEDULING, PROVIDER_HELD, and intermediate COMPLETED.')
    api_status: str | None = Field(description='Recorded provider status with original casing, or submission reason INSUFFICIENT_WALLET_BALANCE while SCHEDULING; null if unknown. Not the full API response.')
    last_status_change: int | None = Field(description='Recorded Unix timestamp in whole seconds; not necessarily the last API poll time.')


class WorkflowReceipt(BaseModel):
    """Recorded workflow state after submission or a cancellation request.

    workflow_id (positive int) is the database ID, not a stage/list index.
    workflow_status (str) is the overall ActionStatus name. Submission confirms
    persistence, not remote execution; cancellation may remain CANCELING while
    background workers contact the provider. Reused keys can return terminal work.
    """

    workflow_id: int = Field(gt=0, description='Positive workflow database ID, independent of stage/action IDs.')
    workflow_status: str = Field(description='Recorded overall workflow status; cancellation may remain CANCELING until confirmed.')


class SandboxDirectoryListing(BaseModel):
    """Registered root paths, without internal directory-validation metadata.

    result (dict[str, list[str]]) maps lowercase machines to exact registered
    filesystem root strings in registration order. Empty lists mean no roots
    for that entry; {} means no matching entries. Implicit /tmp and staging
    allowances are excluded. Listing performs no authentication or path probes.
    """

    result: dict[str, list[str]] = Field(description='Registered filesystem roots grouped by lowercase machine name. Lists contain path strings, including roots awaiting validation. Empty lists mean no registered roots; an empty object means no matching machines. Implicit /tmp and staging allowances are excluded.')


class WorkflowListing(BaseModel):
    """result (list[WorkflowSummary]) lists workflows in ascending database-ID order."""

    result: list[WorkflowSummary]


class WorkflowActionStatus(BaseModel):
    """Action database ID (positive int) and its recorded ActionStatus name (str)."""

    action_id: int = Field(gt=0, description='Global action database ID, not a workflow ID or stage index.')
    action_status: str = Field(description='Latest recorded manager ActionStatus name, or queued status before a manager record exists. No provider polling.')


class WorkflowActionListing(BaseModel):
    """result (list[WorkflowActionStatus]) contains all workflow actions in stage order."""

    result: list[WorkflowActionStatus] = Field(description='All actions in the selected workflow, ordered by their zero-based workflow stage; includes pending and historical stages.')
