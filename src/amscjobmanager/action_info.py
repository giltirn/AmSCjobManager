"""Registry-backed Pydantic action definitions and manager execution details."""

from dataclasses import is_dataclass
from typing import Annotated, Literal, Union, get_args, get_origin, get_type_hints

from pydantic import BaseModel, Field, TypeAdapter
from pydantic_core import core_schema

from .actions_base import ActionDefinition


class ActionExecutionDetails(BaseModel):
    """Recorded execution identity and status, independent of the action definition.

    action_id/workflow_id are positive database IDs; action_type is the Python
    class name and action_status is an ActionStatus name. last_update uses Unix
    seconds. api_key is a provider task/job ID, never an authentication token;
    api_status is its raw state or manager reason. None means unrecorded or
    inapplicable. Managers define and register subclasses with their own fields
    and a unique literal string execution_type discriminator.
    """

    action_id: int
    workflow_id: int
    action_type: str
    action_status: str
    last_update: int
    api_key: str | None
    api_status: str | None


class _RegisteredDetailsSchema:
    """Share registry-backed Pydantic fields between action and execution details."""

    def __init__(self, base_type: type, discriminator: str, name: str):
        """Initialize an empty registry and Pydantic annotation hook.

        base_type is the required Python superclass; discriminator (str) names
        its concrete classes' literal string tag field; name (str) labels errors.
        Return None. schemas maps tags to classes; adapter is the current union
        TypeAdapter, or None until a concrete class has registered.
        """
        self.base_type = base_type
        self.discriminator = discriminator
        self.name = name
        self.schemas: dict[str, type] = {}
        self.adapter: TypeAdapter | None = None

    def register(self, model_type: type) -> type:
        """Register model_type (concrete subclass) and return it unchanged.

        Require a dataclass or Pydantic model and one literal string tag.
        Reject conflicting tags without changing the registry. Publish a new
        discriminated-union adapter only after its JSON Schema can be generated.
        """
        if not isinstance(model_type, type) or not issubclass(model_type, self.base_type):
            raise ValueError(f'{self.name} schemas must derive from {self.base_type.__name__}')
        annotation = get_type_hints(model_type).get(self.discriminator)
        tags = get_args(annotation)
        if get_origin(annotation) is not Literal or len(tags) != 1 or not isinstance(tags[0], str):
            raise ValueError(f'{self.name} schemas require a single literal string {self.discriminator} tag')
        if tags[0] in self.schemas and self.schemas[tags[0]] is not model_type:
            raise ValueError(f'Duplicate {self.name} schema type: {tags[0]}')
        if not is_dataclass(model_type) and not issubclass(model_type, BaseModel):
            raise ValueError(f'{self.name} schemas must be dataclasses or Pydantic models')

        schemas = {**self.schemas, tags[0]: model_type}
        adapter = TypeAdapter(Annotated[Union[tuple(schemas.values())], Field(discriminator=self.discriminator)])
        adapter.json_schema(mode='serialization')
        self.schemas[tags[0]] = model_type
        self.adapter = adapter
        return model_type

    def __get_pydantic_core_schema__(self, source_type, handler):
        """Build a field that preserves Python instances and parses registered JSON types.

        source_type is the annotated base; handler is Pydantic's core-schema
        builder. Return a core schema using this registry at validation and
        serialization time. Native instances need no revalidation; dictionary
        and JSON input must select a registered class using its discriminator.
        """
        validate = core_schema.no_info_plain_validator_function(self.validateDetails)
        return core_schema.json_or_python_schema(
            json_schema=validate,
            python_schema=core_schema.union_schema([core_schema.is_instance_schema(self.base_type), validate]),
            serialization=core_schema.plain_serializer_function_ser_schema(self.serializeDetails, info_arg=True),
        )

    def __get_pydantic_json_schema__(self, schema, handler):
        """Advertise this registry's current concrete union through Pydantic.

        schema is this field's core schema; handler is the JSON Schema builder.
        Return its JSON-schema dict with complete variant fields and a
        discriminator mapping. No model rebuild is required after registration.
        """
        if self.adapter is None:
            raise ValueError(f'No {self.name} inspection schemas are registered')
        return handler(self.adapter.core_schema)

    def validateDetails(self, value):
        """Parse value (field dictionary/JSON value) into a registered concrete instance.

        Return a dataclass or Pydantic model selected by its discriminator.
        Reject unknown or missing tags. Existing Python instances take the
        separate instance-preserving branch of the field's core schema.
        """
        if self.adapter is None:
            raise ValueError(f'No {self.name} inspection schemas are registered')
        return self.adapter.validate_python(value)

    def serializeDetails(self, value, info):
        """Serialize a concrete Python details object without dropping subclass fields.

        value is an action dataclass or execution model; info is Pydantic's
        serialization context. Return its full field dict in Python/JSON mode,
        honoring nested filters and serializers. Native unregistered extensions
        remain inspectable; the MCP callable separately rejects their schemas.
        """
        return TypeAdapter(type(value)).dump_python(value, mode=info.mode,
            include=info.include, exclude=info.exclude, by_alias=info.by_alias,
            exclude_unset=info.exclude_unset, exclude_defaults=info.exclude_defaults,
            exclude_none=info.exclude_none, round_trip=info.round_trip, context=info.context)


_action_schema = _RegisteredDetailsSchema(ActionDefinition, 'type', 'action')
"""Action-definition registry and Pydantic field hook, populated by action modules."""

_execution_schema = _RegisteredDetailsSchema(ActionExecutionDetails, 'execution_type', 'execution')
"""Execution-details registry and Pydantic field hook, populated by manager modules."""


def registerActionSchema(action_type: type) -> type:
    """Register an action dataclass schema and return action_type (class) unchanged.

    Apply above @dataclass; require an ActionDefinition subclass with a unique
    literal string type tag. Registration enables inspection schemas only, not
    workflow submission. Import custom classes before server tool discovery.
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


def hasActionExecutionSchema(details_type: type) -> bool:
    """Return whether details_type (concrete execution class) is registered, without mutation."""
    return details_type in _execution_schema.schemas.values()


class ManagedActionDetails(BaseModel):
    """Complete action dataclass and manager-owned execution model, with registered schemas."""

    definition: Annotated[ActionDefinition, _action_schema]
    execution: Annotated[ActionExecutionDetails, _execution_schema]


class ActionInfo(BaseModel):
    """Action identity, complete definition, and optional recorded execution details.

    IDs are positive database keys; workflow_stage is zero-based. action_status
    is the latest recorded manager status when present, otherwise the queued
    status. definition is the concrete action dataclass, retaining unexpanded
    paths. execution is the manager's concrete details model, or None before a
    manager record exists. Both fields advertise their registered unions
    directly. Reads do not poll providers or change stored records.
    """

    action_id: int = Field(description='Positive global action database ID.')
    workflow_id: int = Field(description='Owning workflow database ID.')
    workflow_stage: int = Field(description='Zero-based action position in the workflow.')
    action_class: str = Field(description='Manager category: COMPUTE, TRANSFER or API.')
    action_type: str = Field(description='Concrete Python action class name.')
    action_status: str = Field(description='Recorded ActionStatus name; no remote poll is performed.')
    definition: Annotated[ActionDefinition, _action_schema] = Field(description='Complete Pydantic action dataclass, including scripts, arguments and dependency metadata.')
    execution: Annotated[ActionExecutionDetails, _execution_schema] | None = Field(description='Registered manager-owned execution details, or null before a manager record exists. execution_type selects the concrete schema. Timestamps use Unix seconds; api_key is a provider task/job ID, never an authentication token.')
