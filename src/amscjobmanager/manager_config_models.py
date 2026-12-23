from pydantic import BaseModel, ConfigDict, Field, StringConstraints, field_validator
from pathlib import Path
from typing import Annotated, Literal

ExplicitPath = Annotated[str, Field(pattern=r"^[^~]*$")]

ResourceLimit = Annotated[int, Field(strict=True, ge=0)]
ResourceName = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]


class ResourceLimits(BaseModel):
    """Default slot counts and case-insensitive overrides for each resource."""

    default_compute: ResourceLimit = 10
    default_transfers: ResourceLimit = 5
    compute: dict[ResourceName, ResourceLimit] = Field(default_factory=dict)
    transfers: dict[ResourceName, ResourceLimit] = Field(default_factory=dict)

    @field_validator('compute', 'transfers')
    @classmethod
    def normalizeKeys(cls, limits: dict[str, int]) -> dict[str, int]:
        """Lowercase resource keys in limits (dict[str, int]) and reject duplicates."""
        normalized = {key.lower(): count for key, count in limits.items()}
        if len(normalized) != len(limits):
            raise ValueError('Duplicate case-insensitive resource names')
        return normalized


class IRIImplementationConfig(BaseModel):
    """User credentials and optional account names for a defined IRI provider."""

    model_config = ConfigDict(extra="forbid")

    accounts: list[Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]] = Field(
        default_factory=list,
        description="Optional user account/project names; discovery adds names in memory when available",
    )
    token_type: Literal["globus", "amsc_pat"] = Field(
        "globus",
        description="Authentication method for this implementation's token file",
    )
    token_path: ExplicitPath = Field(
        ...,
        description="Path to a Globus token file or an AMSC PAT JSON file",
    )

class GlobusPersonalEndpointConfig(BaseModel):
    endpoint_uuid: str = Field(
        ...,
        description="UUID of the personal Globus endpoint",
    )
    staging_directory_globus: ExplicitPath = Field(
        ...,
        description="Staging directory path as seen by the Globus endpoint",
    )
    staging_directory_local: ExplicitPath = Field(
        ...,
        description="Staging directory path as seen by the manager host OS",
    )


class IRISettings(BaseModel):
    """User credentials and account settings for the IRI backend."""

    model_config = ConfigDict(extra="forbid")
    providers: dict[str, IRIImplementationConfig] = Field(default_factory=dict)
    transferapi_key_path: ExplicitPath | None = None


class GlobusSettings(BaseModel):
    """Settings for the first-party Globus Transfer login and token cache."""

    model_config = ConfigDict(extra="forbid")
    token_path: ExplicitPath | None = None
    client_id: str | None = None


class SSHUserSettings(BaseModel):
    """Client-side SSH identity and host-key settings for a target machine."""

    model_config = ConfigDict(extra="forbid")
    username: ResourceName | None = None
    identity_file: ExplicitPath | None = None
    known_hosts: ExplicitPath | None = None


class ImplementationSettings(BaseModel):
    """User settings grouped by general API implementation."""

    model_config = ConfigDict(extra="forbid")
    iri: IRISettings = Field(default_factory=IRISettings)
    globus: GlobusSettings = Field(default_factory=GlobusSettings)
    ssh: dict[ResourceName, SSHUserSettings] = Field(default_factory=dict)


class ManagerConfig(BaseModel):
    """Version-2 user configuration for the workflow manager."""

    model_config = ConfigDict(extra="forbid")
    schema_version: Literal[2] = 2
    implementations: ImplementationSettings = Field(default_factory=ImplementationSettings)
    resource_limits: ResourceLimits = Field(default_factory=ResourceLimits,
                                            description="Action slot limits by compute machine and Globus collection UUID")
    site_configuration_directory: ExplicitPath | None = Field(
        None, description="Directory for user site definitions and discovery results",
    )
    sandbox_directories: dict[str, list[ExplicitPath]] = Field(
        ...,
        description="A map of machine names to base sandbox directories",
    )
    globus_personal_endpoint: GlobusPersonalEndpointConfig | None = Field(
        None,
        description="Optional personal Globus endpoint and its manager-accessible staging directory",
    )

    @classmethod
    def write_template_json(
        cls, output_path: str | Path = "manager-config-template.json"
    ) -> Path:
        """Write a non-destructive NERSC manager configuration template."""
        if "~" in str(output_path):
            raise ValueError("Configuration paths containing '~' are not supported")
        output_path = Path(output_path)
        if output_path.exists():
            return output_path

        template = cls(
            site_configuration_directory="/path/to/site-configurations",
            implementations=ImplementationSettings(iri=IRISettings(
                providers={"nersc": IRIImplementationConfig(
                    token_type="globus", token_path="/path/to/nersc-iri-token.json",
                )},
            )),
            sandbox_directories={
                "perlmutter": ["/path/to/perlmutter-sandbox"],
                "local": ["/path/to/local-sandbox"],
            },
            globus_personal_endpoint=GlobusPersonalEndpointConfig(
                endpoint_uuid="your-personal-globus-endpoint-uuid",
                staging_directory_globus="/path/on/personal/endpoint",
                staging_directory_local="/path/as/seen/by/manager",
            ),
        )
        output_path.write_text(template.model_dump_json(indent=2) + "\n")
        return output_path
