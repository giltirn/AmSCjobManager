"""Registered, curated action descriptions shared by Python and MCP inspection."""

from typing import Annotated
from pydantic import BaseModel, ConfigDict
from .schema_registry import RegisteredSchema


class ActionSummary(BaseModel):
    """Base for curated fields; subclasses declare a unique literal summary_type.

    Register concrete models before inspection or server discovery. Fields are
    implementation-owned and exclude execution state. Unknown fields are rejected.
    """

    model_config = ConfigDict(extra='forbid')


_summary_schema = RegisteredSchema(ActionSummary, 'summary_type', 'action summary')
"""Registry supplying validation, serialization, and concrete summary JSON schemas."""


def registerActionSummarySchema(summary_type: type[ActionSummary]) -> type[ActionSummary]:
    """Register summary_type (ActionSummary subclass) and return the class unchanged.

    Require a unique literal string summary_type field and a serializable schema.
    Apply as a decorator to custom summary models before they are returned.
    """
    return _summary_schema.register(summary_type)


ActionSummaryType = Annotated[ActionSummary, _summary_schema]

"""Pydantic field type exposing the registered concrete summary union."""
