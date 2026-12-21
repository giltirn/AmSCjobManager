"""Shared schema for packaged and user-cached IRI implementation definitions."""

from typing import Any, Literal
from urllib.parse import urlsplit

from pydantic import BaseModel, ConfigDict, Field, StrictStr, field_validator, model_validator

from ...site_configuration import SiteConfigurationPayload, registerSiteConfigurationSchema


class DiscoveredMachine(BaseModel):
    model_config = ConfigDict(extra="allow")

    iriapi_group: str | None = None
    iriapi_resource_name: str | None = None
    iriapi_resource_id: str | None = None
    mounted_filesystems: list[str] = Field(default_factory=list)
    queues: list[tuple[str, str]] = Field(default_factory=list)
    prepare_compute_arguments: StrictStr | None = Field(default=None,
        description='Trusted Python snippet modifying job_args before compute submission; machine is the normalized target name. None disables preparation.')

    @field_validator('prepare_compute_arguments')
    @classmethod
    def validateComputeArgumentPreparation(cls, value: str | None) -> str | None:
        """Check snippet syntax without executing it and return value unchanged.

        cls is DiscoveredMachine; value (str | None) is trusted preparation code
        or None to disable it. Invalid Python raises a configuration error.
        """
        if value is not None:
            try:
                compile(value, '<prepare_compute_arguments>', 'exec')
            except SyntaxError as exc:
                raise ValueError(f'Invalid prepare_compute_arguments: {exc}') from exc
        return value

    @model_validator(mode="after")
    def _validate_resource_reference(self):
        if not self.iriapi_resource_id and not self.iriapi_resource_name:
            raise ValueError("A discovered machine needs a resource ID or name")
        return self


@registerSiteConfigurationSchema
class DiscoveredImplementation(SiteConfigurationPayload):
    """IRI configuration used by the resource and filesystem routers."""

    model_config = ConfigDict(extra="allow")

    api_implementation: Literal["iri"]
    api_base: str
    api_version: int = Field(strict=True, ge=1, le=2)
    status_resources_supports_filters: bool
    machines: dict[str, DiscoveredMachine]
    filesystems: dict[str, dict[str, Any]] = Field(default_factory=dict)

    @model_validator(mode="after")
    def _validate_machine_mounts(self):
        for name, machine in self.machines.items():
            if name != name.lower() or name == "local":
                raise ValueError(f"Discovered machine name must be lowercase and cannot be 'local': {name!r}")
            unknown = set(machine.mounted_filesystems) - self.filesystems.keys()
            if unknown:
                raise ValueError(f"Discovered machine {name!r} references unknown filesystems: {sorted(unknown)}")
        return self


    @model_validator(mode="after")
    def _validate_api_root(self):
        """Return the validated definition after checking its configured HTTP(S) API root."""
        url = urlsplit(self.api_base)
        if url.scheme not in {"http", "https"} or not url.netloc or url.username or url.password or url.query or url.fragment:
            raise ValueError("IRI API root must be an HTTP(S) URL without credentials, query parameters, or fragments")
        return self


