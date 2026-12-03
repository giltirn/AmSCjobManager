from . import globals
from pydantic import BaseModel, Field, StringConstraints, field_validator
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


if globals.api_impl in ("SPOOF", "IRI"):
    class IRIImplementationConfig(BaseModel):
        accounts: list[Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]] = Field(
            default_factory=list,
            description="Optional user account/project names; discovery adds names in memory when available",
        )
        api_url: str | None = Field(
            None,
            description="Optional IRI API root or Swagger page URL used for configuration discovery",
        )
        api_version: int | None = Field(
            None, strict=True, ge=1, le=2,
            description="IRI API version (1 or 2); prompted for an unknown provider if omitted",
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


    class ManagerConfig(BaseModel):
        resource_limits: ResourceLimits = Field(default_factory=ResourceLimits,
                                                description="Action slot limits by compute machine and Globus collection UUID")
        local_mpi_launcher: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, pattern=r"^[^~]*$")] | None = Field(
            None,
            description="Optional local MPI launcher executable (e.g. mpiexec); null permits only single-rank local execution",
        )
        iri_config_cache_directory: ExplicitPath | None = Field(
            None,
            description="Directory for discovered IRI implementation configuration; required when discovery is used",
        )
        iri_implementations: dict[str, IRIImplementationConfig] = Field(
            ...,
            description="IRI compute/filesystem implementations to initialize",
        )
        transferapi_key_path: ExplicitPath | None = Field(
            None,
            description="Optional Data Transfer API token path; omit to disable Globus transfer authentication",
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
                iri_config_cache_directory="/path/to/iri-config-cache",
                iri_implementations={
                    "nersc": IRIImplementationConfig(
                        token_type="globus",
                        token_path="/path/to/nersc-iri-token.json"
                    ),
                },
                transferapi_key_path="/path/to/iri-transfer-token.json",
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
else:
    raise Exception("Unknown API implementation")
