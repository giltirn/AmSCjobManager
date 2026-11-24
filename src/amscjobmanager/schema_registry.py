"""Shared discriminated-schema registration and Pydantic field integration."""

from dataclasses import is_dataclass
from typing import Annotated, Literal, Union, get_args, get_origin, get_type_hints

from pydantic import BaseModel, Field, TypeAdapter
from pydantic_core import core_schema


class RegisteredSchema:
    """Register concrete classes and expose their union through a Pydantic field."""

    def __init__(self, base_type: type, discriminator: str, name: str):
        """Initialize an empty class registry and its Pydantic annotation hook.

        base_type is the required superclass; discriminator (str) names each
        concrete class's literal string tag field; name (str) labels errors.
        Require registered concrete classes for Python instances and registered
        tags for dictionary/JSON input. Return None. schemas maps tags to classes;
        adapter is their union TypeAdapter, or None before first registration.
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
        union adapter only after its validation and serialization JSON schemas
        can both be generated. Domain-specific restrictions belong to callers.
        """
        # Check the class contract before assembling a replacement union.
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

        # Leave existing adapters usable if the proposed schema is invalid.
        schemas = {**self.schemas, tags[0]: model_type}
        concrete = TypeAdapter(model_type)
        adapter = TypeAdapter(Annotated[Union[tuple(schemas.values())], Field(discriminator=self.discriminator)])
        for mode in ('validation', 'serialization'):
            # Pydantic can omit an invalid union branch during JSON Schema
            # generation, so check the proposed class independently as well.
            concrete.json_schema(mode=mode)
            adapter.json_schema(mode=mode)
        self.schemas[tags[0]] = model_type
        self.adapter = adapter
        return model_type

    def __get_pydantic_core_schema__(self, source_type, handler):
        """Build registry-backed validation and serialization for a Pydantic field.

        source_type is the annotated base; handler is Pydantic's core-schema
        builder. Return a core schema requiring registered concrete classes.
        Existing instances retain their identity without revalidation; parse
        dictionaries/JSON using the registered discriminator. No model rebuild
        is required after registration.
        """
        return core_schema.no_info_plain_validator_function(self.validateValue,
            serialization=core_schema.plain_serializer_function_ser_schema(self.serializeValue, info_arg=True),
        )

    def __get_pydantic_json_schema__(self, schema, handler):
        """Advertise the current concrete union through Pydantic's JSON Schema builder.

        schema is this field's core schema; handler builds its JSON Schema.
        Return a dict with complete variants and their discriminator mapping.
        Fail clearly if no classes have registered.
        """
        if self.adapter is None:
            raise ValueError(f'No {self.name} schemas are registered')
        return handler(self.adapter.core_schema)

    def validateValue(self, value):
        """Validate value (instance or dictionary) against the registered concrete classes.

        Return an existing registered instance unchanged, or parse a dictionary
        into its concrete dataclass/Pydantic model using the discriminator.
        Reject unregistered classes, including subclasses of registered types,
        and unknown or missing dictionary tags. Do not revalidate known instances.
        """
        if isinstance(value, self.base_type):
            if type(value) not in self.schemas.values():
                raise ValueError(f'Unregistered {self.name}: {type(value).__name__}')
            return value
        if self.adapter is None:
            raise ValueError(f'No {self.name} schemas are registered')
        return self.adapter.validate_python(value)

    def serializeValue(self, value, info):
        """Serialize a concrete object without dropping subclass fields.

        value is a dataclass/Pydantic model; info supplies Pydantic's Python/JSON
        mode, nested filters and serializer context. Return its field dict while
        honoring those settings and concrete field serializers. Reject
        unregistered classes, including objects introduced through mutation.
        """
        if type(value) not in self.schemas.values():
            raise ValueError(f'Unregistered {self.name}: {type(value).__name__}')
        return TypeAdapter(type(value)).dump_python(value, mode=info.mode,
            include=info.include, exclude=info.exclude, by_alias=info.by_alias,
            exclude_unset=info.exclude_unset, exclude_defaults=info.exclude_defaults,
            exclude_none=info.exclude_none, round_trip=info.round_trip, context=info.context)
