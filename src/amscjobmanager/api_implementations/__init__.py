"""Machine backends used by the general API."""

# Register the local payload before the IRI backend loads bundled site definitions.
from .local import configuration as _local_configuration
