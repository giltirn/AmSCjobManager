"""Register the built-in machine backends for general API setup."""

from . import iri, local, local_slurm, ssh
from .registry import registerMachineBackend


registerMachineBackend("iri", iri)
registerMachineBackend("local", local)
registerMachineBackend("local_slurm", local_slurm)
registerMachineBackend("ssh", ssh)
