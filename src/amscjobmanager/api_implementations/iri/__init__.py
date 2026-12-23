"""Public IRI API.

Authentication and lifecycle helpers remain in their owning modules rather
than being re-exported here. Setup supplies configuration; subsequent
operations retrieve the state they need internally.
"""

from .config import (
    IRI_IMPLEMENTATIONS, MACHINE_IMPLEMENTATIONS,
    getImplementationAPIVersion, registerImplementation,
)
from .state import (
    getConfiguredImplementations, getImplementationClient,
    getMachineImplementation, getPersonalStagingConfiguration,
    listSpecialGlobusEndpoints, replaceSpecialGlobusEndpoint, setupWorkflowAgent,
    setupWorkflowAgentFromConfig,
)
from .discovery import (
    discoverImplementation, loadCachedImplementation, loadCachedImplementations,
)
from .rest import delete, get, post, put, submitTask, waitTask
from .resources import (
    getKnownMachines, getMachineQueues, getProjectAllocation, getResource,
    getResourceID, getResources, getUserAccountProjects, getUserProjectIDmap,
    getUsername,
    queryMachineStatus,
)
from .filesystem import (
    downloadFile, downloadFileContents, getMountedFilesystems,
    getStorageResourcePaths, pathStat, pathType, remoteChmod, remoteLs,
    remoteMkdir, uploadBytes,
)
from ... import globus
from ...globus import (
    cancelGlobusTransfer, createGlobusStagingDirectory, downloadFileGlobus,
    findGlobusTransferByLabel,
    findGlobusTransfersByLabel, globusCopy,
    globusTransferStatus, uploadFileGlobus,
    remoteLsGlobus, remoteMkdirGlobus, pathStatGlobus, pathTypeGlobus,
)
from .compute import (
    cancelJob, executeBatchJobCompat, executeJob, findJobByName, getJobState,
)


def getRemoteGlobusLocation(machine: str, remote_filesystem_path: str) -> tuple[str, str]:
    """Return the collection and path for an absolute IRI machine filesystem path.

    machine selects the site. Preserve the IRI diagnostic for a path known to
    the site but unavailable on that machine's mounted filesystems.
    """
    from .filesystem import getUnmountedFilesystemError

    try:
        return globus.getRemoteGlobusLocation(machine, remote_filesystem_path)
    except ValueError:
        path = globus._absolute_remote_path(remote_filesystem_path)
        error = getUnmountedFilesystemError(machine, path, "storage_resource_paths")
        if error is not None:
            raise error from None
        raise


__all__ = [
    "IRI_IMPLEMENTATIONS", "MACHINE_IMPLEMENTATIONS",
    "getImplementationAPIVersion", "registerImplementation",
    "setupWorkflowAgent", "setupWorkflowAgentFromConfig", "getConfiguredImplementations",
    "getImplementationClient", "getMachineImplementation",
    "getPersonalStagingConfiguration", "listSpecialGlobusEndpoints",
    "replaceSpecialGlobusEndpoint", "discoverImplementation",
    "loadCachedImplementation", "loadCachedImplementations",
    "get", "put", "post", "delete", "submitTask", "waitTask",
    "getKnownMachines", "getMachineQueues", "getProjectAllocation",
    "getResource", "getResourceID", "getResources", "getUserAccountProjects",
    "getUserProjectIDmap", "getUsername", "queryMachineStatus", "downloadFile",
    "downloadFileContents", "getMountedFilesystems", "getStorageResourcePaths",
    "pathStat", "pathType", "remoteChmod", "remoteLs", "remoteMkdir",
    "uploadBytes", "cancelGlobusTransfer", "createGlobusStagingDirectory", "downloadFileGlobus",
    "findGlobusTransferByLabel", "findGlobusTransfersByLabel",
    "getRemoteGlobusLocation", "globusCopy", "globusTransferStatus",
    "uploadFileGlobus", "cancelJob", "executeBatchJobCompat", "executeJob",
    "remoteLsGlobus", "remoteMkdirGlobus", "pathStatGlobus", "pathTypeGlobus",
    "findJobByName", "getJobState",
]
