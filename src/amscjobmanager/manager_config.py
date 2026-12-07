from pathlib import Path
from pydantic import ValidationError
from .api_general import setupWorkflowAgentFromConfig
from . import globals
from .manager_config_models import ManagerConfig, ResourceLimits

_default_resource_limits = ResourceLimits()
"""Process-wide admission defaults for new workflow data instances."""


if globals.api_impl in ("SPOOF", "IRI"):
    def setupManager(config: ManagerConfig | str | Path) -> None:
        """Configure the API and set resource limits for future workflow managers.

        config is a validated ManagerConfig or the path to a JSON config file
        as a string or pathlib.Path. Read and validate file inputs. Return None.
        Publish a copy of the resource limits once API setup succeeds.
        """
        global _default_resource_limits
        if isinstance(config, (str, Path)):
            config = readManagerConfigFile(config)
        setupWorkflowAgentFromConfig(config)
        _default_resource_limits = config.resource_limits.model_copy(deep=True)
else:
    raise Exception("Unknown API implementation")


def getDefaultResourceLimits() -> ResourceLimits:
    """Return an independent copy of the current ResourceLimits defaults.

    Take no arguments. Use the limits from the last successful setupManager
    call or the built-in limits before the first call.
    """
    return _default_resource_limits.model_copy(deep=True)


def readManagerConfigFile(filename: str | Path) -> ManagerConfig:
    """Read a JSON configuration file and return the validated ManagerConfig.

    filename is the file's path as a string or pathlib.Path.
    """
    if "~" in str(filename):
        raise ValueError("Configuration paths containing '~' are not supported")
    try:
        config = ManagerConfig.model_validate_json(Path(filename).read_text())
    except ValidationError as e:
        raise Exception(f"Could not parse manager config {filename}: {e}")
    return config
