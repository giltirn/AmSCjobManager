"""Shared file format for bundled site definitions and user overrides."""

from functools import cache
from importlib.resources import files
from importlib.resources.abc import Traversable
from pathlib import Path
from typing import Annotated, Any, Literal, Self

from pydantic import BaseModel, ConfigDict, Field, model_validator

from .schema_registry import RegisteredSchema


class SiteConfigurationPayload(BaseModel):
    """Base for backend payloads with a literal api_implementation tag."""

    api_implementation: str


_site_configuration_schema = RegisteredSchema(SiteConfigurationPayload, "api_implementation", "site configuration")


def registerSiteConfigurationSchema[Payload: SiteConfigurationPayload](payload_type: type[Payload]) -> type[Payload]:
    """Register a payload model class under its literal tag and return the class unchanged.

    payload_type derives from SiteConfigurationPayload. Apply the decorator
    before loading files that use its api_implementation tag.
    """
    return _site_configuration_schema.register(payload_type)


class SiteConfiguration(BaseModel):
    """Identify a named definition and its backend-specific configuration schema."""

    model_config = ConfigDict(extra="forbid")

    schema_version: Literal[2]
    name: str = Field(pattern=r"^[a-z][a-z0-9_-]*$")
    configuration: Annotated[SiteConfigurationPayload, _site_configuration_schema]
    metadata: dict[str, Any] = Field(default_factory=dict)

    @model_validator(mode="before")
    @classmethod
    def upgradeLegacyLayout(cls, data: Any) -> Any:
        """Return raw data with the discriminator inside its configuration payload.

        data is the raw model input. Translate version-1 IRI caches and the
        initial version-2 layout. Other inputs pass through for validation.
        """
        if not isinstance(data, dict) or not isinstance(configuration := data.get("configuration"), dict):
            return data
        if "api_implementation" in configuration:
            return data
        version = data.get("schema_version", 1)
        if type(version) is not int:
            return data
        if version == 1 and "implementation" in data and "api_implementation" not in data:
            data = data.copy()
            data["name"] = data.pop("implementation")
            data["schema_version"] = 2
            tag = "iri"
        elif version == 2 and "api_implementation" in data:
            data = data.copy()
            tag = data.pop("api_implementation")
        else:
            return data
        data["configuration"] = {"api_implementation": tag, **configuration}
        return data

    @classmethod
    def fromFile(cls, path: Path | Traversable) -> Self:
        """Read and validate a definition from path (filesystem or package resource).

        Return the validated instance of cls. The file stem must match its name.
        """
        definition = cls.model_validate_json(path.read_text(encoding="utf-8"))
        if path.name != f"{definition.name}.json":
            raise ValueError("Configuration filename must match its definition name")
        return definition


def loadSiteConfigurations(directory: Path | Traversable) -> dict[str, SiteConfiguration]:
    """Read JSON definitions from directory using their registered payload schemas.

    directory is a filesystem path or package resource. Return a dict keyed
    by definition name, or {} for a missing directory. Read and validation
    errors include the offending filename.
    """
    if not directory.is_dir():
        return {}
    definitions = {}
    for path in sorted(directory.iterdir(), key=lambda entry: entry.name):
        if path.is_file() and path.name.endswith(".json"):
            try:
                definition = SiteConfiguration.fromFile(path)
            except (ValueError, OSError) as exc:
                raise ValueError(f"Cannot load site configuration {str(path)!r}: {exc}") from exc
            definitions[definition.name] = definition
    return definitions


@cache
def getPackagedSiteConfigurations() -> dict[str, SiteConfiguration]:
    """Return the bundled site definitions keyed by name after backend schemas register."""
    return loadSiteConfigurations(files("amscjobmanager").joinpath("site_configurations"))
