"""Shared file format for bundled site definitions and user overrides."""

from functools import cache
from importlib.resources import files
from importlib.resources.abc import Traversable
from pathlib import Path, PurePosixPath
from typing import Annotated, Any, Literal, Self
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, TypeAdapter, field_validator, model_validator

from .schema_registry import RegisteredSchema


GLOBUS_ALIASES_FILENAME = "globus_aliases.json"
_globus_aliases_schema = TypeAdapter(dict[str, UUID])


class GlobusFilesystem(BaseModel):
    """Map absolute machine filesystem roots to an absolute root in one collection."""

    model_config = ConfigDict(extra="forbid")
    endpoint: str = Field(min_length=1)
    filesystem_roots: list[str] = Field(min_length=1)
    globus_root: str
    requires_data_access: bool = False

    @field_validator("filesystem_roots", "globus_root")
    @classmethod
    def validateRoots(cls, value: str | list[str]) -> str | list[str]:
        """Return value unchanged if each filesystem or collection root is absolute and unambiguous."""
        for root in ([value] if isinstance(value, str) else value):
            path = PurePosixPath(root)
            if not path.is_absolute() or root.startswith("//") or ".." in path.parts or "~" in root:
                raise ValueError("Globus mapping roots must be absolute paths without '..' or '~'")
        return value


class GlobusSiteConfiguration(BaseModel):
    """Declare optional collection aliases and filesystem mappings by machine."""

    model_config = ConfigDict(extra="forbid")
    aliases: dict[str, UUID] = Field(default_factory=dict)
    machines: dict[str, list[GlobusFilesystem]] = Field(default_factory=dict)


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
    globus: GlobusSiteConfiguration | None = None
    metadata: dict[str, Any] = Field(default_factory=dict)

    def getGlobusConfiguration(self) -> GlobusSiteConfiguration | None:
        """Return shared collection mappings, normalizing older Slurm and IRI layouts.

        Take no arguments. An explicit common section supersedes backend-specific
        legacy mappings. None means the site supplies no Globus mappings.
        """
        if self.globus is not None:
            return self.globus
        payload = self.configuration.model_dump(mode="json")
        machines = {}
        if payload["api_implementation"] == "local_slurm" and payload.get("globus_filesystems"):
            machines[payload["machine"]] = payload["globus_filesystems"]
        elif payload["api_implementation"] == "iri":
            filesystems = payload.get("filesystems", {})
            for machine, spec in payload.get("machines", {}).items():
                routes = [route for mount in spec.get("mounted_filesystems", [])
                          for route in filesystems[mount].get("globus_filesystems", [])]
                if routes:
                    machines[machine] = routes
        return GlobusSiteConfiguration.model_validate({"machines": machines}) if machines else None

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
    by definition name, or {} for a missing directory. The reserved standalone
    Globus aliases file is read separately. Errors include the filename.
    """
    if not directory.is_dir():
        return {}
    definitions = {}
    for path in sorted(directory.iterdir(), key=lambda entry: entry.name):
        if path.name != GLOBUS_ALIASES_FILENAME and path.is_file() and path.name.endswith(".json"):
            try:
                definition = SiteConfiguration.fromFile(path)
            except (ValueError, OSError) as exc:
                raise ValueError(f"Cannot load site configuration {str(path)!r}: {exc}") from exc
            definitions[definition.name] = definition
    return definitions


def loadGlobusAliases(directory: Path | Traversable) -> dict[str, UUID]:
    """Read standalone collection aliases from a filesystem or package directory.

    Return the alias-to-UUID mapping in globus_aliases.json, or an empty
    dictionary if the file is absent. Report invalid entries with the filename.
    """
    path = directory.joinpath(GLOBUS_ALIASES_FILENAME)
    if not path.is_file():
        return {}
    try:
        return _globus_aliases_schema.validate_json(path.read_text(encoding="utf-8"))
    except (ValueError, OSError) as exc:
        raise ValueError(f"Cannot load Globus aliases {str(path)!r}: {exc}") from exc


@cache
def getPackagedSiteConfigurations() -> dict[str, SiteConfiguration]:
    """Return the bundled site definitions keyed by name after backend schemas register."""
    return loadSiteConfigurations(files("amscjobmanager").joinpath("site_configurations"))
