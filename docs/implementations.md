# IRI, local execution, Slurm, and SPOOF

[Documentation home](../README.md#documentation)

General API calls select a backend by machine and optional `api_impl`.
IRI targets use `iri`, and manager-host targets can offer `exec`, `mpi`, or
`slurm`. The `SPOOF` environment override selects simulation process-wide.

## Capability summary

| Behavior | IRI remote machines | Local exec/MPI | SPOOF |
| --- | --- | --- | --- |
| Compute submission | Real provider jobs | Real shell processes on the manager host | Simulated completion |
| Globus collection transfers | Real transfers through the IRI movement service | Use a configured personal collection for OS-visible files | Simulated tasks |
| Filesystem operations | Provider-dependent, with some Globus fallbacks | Local listings, permissions, metadata, uploads, and downloads | Mostly logs and fixed illustrative responses |
| Authentication | Provider tokens; separate transfer credentials | No remote token needed for local operations | No tokens read |
| Resource availability | Queries IRI resource status | Reports up | Reports up |
| Remote cancellation | Compute and Globus APIs | Terminates the local job's process group | Simulated cancellation |
| State after process restart | Persistent workflow DB plus remote discovery | Limited local status tracking; see below | Simulated remote state is lost |
| Sandbox enforcement | Supported writes are checked; see exceptions | Local data outputs and run directories are checked | Real local downloads are checked; remote mutations are simulated |

## IRI

IRI supplies compute, filesystem, and resource APIs through facility-specific
providers. A provider tag such as `nersc` identifies an API implementation; a
machine name such as `perlmutter` identifies a resource within that provider.
Globus collection UUIDs identify data access locations and are a third kind of
identifier.

Built-in definitions include NERSC, ALCF, and OLCF machines. Treat the definitions in
[`site_configurations/`](../src/amscjobmanager/site_configurations/) as the
source for default names and routes. Same-name definitions in the user cache
replace those defaults in full. Calls requiring a provider fail if its credentials
were not configured. API v1 and v2 differ in available queries and request
formats; for example, remote `getUsername()` requires v2.

### Perlmutter CPU and GPU requests

Use the single `perlmutter` target for both CPU and GPU submissions. The packaged
machine-specific preparation policy applies to executable and compatibility-script
submissions, including direct API calls:

| `gpus_per_rank` | Supplied account | Submitted account | GPU resource field |
| --- | --- | --- | --- |
| `0` | `amsc013` | `amsc013` | Omitted |
| `1` (or another positive count) | `amsc013` | `amsc013_g` | Requested count |
| `1` (or another positive count) | `amsc013_g` | `amsc013_g` | Requested count |
| `0` | `amsc013_g` | Wrapper raises `ValueError` before submission | No request |

Thus CPU requests use the base account name; GPU requests accept either form,
appending `_g` internally only when it is missing. Account discovery returns
names unchanged, so callers can use the same discovered base account for both.
The provider field `gpu_cores_per_process` is omitted for zero-GPU IRI requests.
See [argument preparation](configuration.md#machine-specific-compute-argument-preparation)
for the JSON hook and cache-override behavior.

The acceptance-only probe submits `/bin/true` for the three valid combinations,
cancels returned jobs immediately, and checks the fourth combination is rejected
by the wrapper. It neither waits for execution nor polls/downloads job logs:

```bash
python test/live/iri/test_perlmutter_resources_live.py manager-config.json \
    --cpu-account amsc013 --gpu-account amsc013_g
```

Use accounts you can access. The script retains a local `/tmp` summary and remote
sandbox directories. Acceptance checks submission policy, not actual node placement.

### Other IRI implementations

ALCF's configuration routes file upload/download operations through Globus where
the filesystem API does not supply them. Those fallbacks require transfer
authentication and a personal collection. Its `pathStat` operation uses Globus
metadata, without requiring a personal collection. Fresh discovery of another provider does
not automatically reproduce these special cases or discover Globus routes.

The OLCF definition supplies `frontier` through the v2 API at
`https://amsc-moderate.s3m.olcf.ornl.gov/api/v2`. Configure its credentials with
`token_type="amsc_pat"` and the PAT JSON path. The manual Globus route uses
**OLCF DTN (Globus 5)** (`36d521b3-c182-4071-b7d5-91db5d380d42`), with `/`
mapped to `/`, preserving absolute filesystem paths. Use `uploadFileGlobus`,
`downloadFileGlobus`, or `globusCopy` for this route. OLCF's packaged definition
also routes listings, path-type checks, stat, mkdir, and file upload/download
through Globus; chmod raises `NotImplementedError`. Metadata and mkdir need
only transfer credentials; file uploads/downloads also require a configured
personal endpoint. The native filesystem mapping to `frontier` at `/` is
retained but bypassed for the configured fallbacks.
The root mapping describes path translation;
configured sandbox checks still restrict writes.

OLCF account discovery is marked unavailable. Set
`implementations.iri.providers.olcf.accounts` in your user configuration to your project
names for account listing and job submission. These names do not provide project
IDs for allocation queries; the smoke test skips that query for this provider.

Frontier's queue list describes the `batch`, `extended`, and `service` partitions
using the [Frontier Slurm policies](https://docs.olcf.ornl.gov/systems/frontier_user_guide.html#slurm).
`debug` and `develop` are QoS classes, not partitions; `service` requires
`develop` QoS. The library forwards `queue` as `queue_name` without a separate
QoS argument, so listing a partition does not configure its required QoS.

An existing `olcf.json` in the user cache replaces this packaged definition in
full. To use the packaged route, move that cache file outside the cache directory
or add the filesystem mapping to your cached definition. Rediscovery currently
does not preserve manually supplied filesystem routes.

## Local execution

Configure a `local` sandbox and select `api_impl="exec"` for direct execution
or `api_impl="mpi"` for the configured MPI launcher. Both use a background
runner that starts a Bash process and manages status, logs, and cancellation.
These two backends run without a scheduler. Local executable jobs require
`nodes=1` and use `ranks_per_node` as their total rank count. The `exec` route
requires one rank. The `mpi` route uses
`launcher -n RANKS executable arguments...`, including for one rank. All processes
run locally; node placement, GPU allocation, account, queue, and time are not
enforced as scheduler resource limits. Arbitrary batch scripts control their
own launcher commands.

In `local.json`, `mpi_launcher` accepts an executable name such as `mpiexec`
or an absolute path. Set `mpi_preamble` to Bash source that prepares the MPI
environment. It runs before the job's pre-launch hook, in the same shell as
the launcher, so it can modify `PATH` or load modules. A nonzero preamble
exit status stops the job before launch. For batch scripts, the preamble runs
before the script body, and `<MPIEXEC>` expands to the configured launcher.
`discover_local_mpi.py` accepts a Bash snippet via `--mpi-preamble` or a file
via `--mpi-preamble-file`, and checks launcher availability in that environment.

Before starting the worker, the runner checks the run directory and resolved
wrapper/log destinations against local sandboxes and `/tmp`, unless explicitly
overridden with `allow_unsafe=True`. It writes `exec_wrap.sh` into the run directory and captures output in
`run.<remote-job-id>.log`. Give simultaneous local jobs distinct run directories
because the wrapper filename is shared within a directory. A local executable
action runs its pre-launch commands, executable, and post-launch commands in
sequence, adding the configured MPI launcher around the executable only.
Pre-launch exports and directory
changes carry into execution. A failing pre-launch skips execution and
post-launch. Post-launch runs in a subshell only after successful execution;
failure in any stage stops the job and marks it failed.

`remoteLs`, `remoteChmod`, `pathStat`, `downloadFileContents`, `remoteMkdir`,
`pathType`, uploads, downloads, and compute submission dispatch locally.
Listings return sorted absolute child paths, including hidden entries.
Permission changes check the resolved target against local sandboxes and `/tmp`
unless `allow_unsafe=True`. File reads and metadata queries are unrestricted;
`pathStat(..., dereference=False)` inspects the symlink itself.
General IRI resource discovery still requires an IRI machine.
`cancelJob("local", jobid)` prevents a queued job from starting or terminates a
running job's process group. It sends `SIGTERM`, escalates to `SIGKILL` after a
one-second grace period, and waits for termination before recording `canceled`.
The caller signals an event and waits for acknowledgment; the worker performs
termination, records the final status, and releases handles. Cancellation wakes
the worker immediately; normal process completion is checked every 0.1 seconds.
Repeated cancellation leaves terminal jobs unchanged. Normal child processes
are included; processes that deliberately detach into a new session are not.
Do not use local execution to test facility scheduler or launcher behavior.

Local job status uses a separate SQLite database, `localjobs.sqlite` by default in
the working directory. Set its path before the first local job/status operation:

```python
from amscjobmanager.local_api import setStatusManagerDatabasePath

setStatusManagerDatabasePath("/absolute/path/localjobs.sqlite")
```

`None` selects an in-memory status database. Stored local statuses do not provide
the remote scheduler's recovery guarantees: process IDs are not used to
reconcile surviving jobs after an application crash. Cancellation handles exist
only in memory and cannot be recovered after a restart. Worker exceptions mark
the job failed; signaling errors are raised to the caller while the worker stays
alive with its handles for cancellation retries.
See [troubleshooting](troubleshooting.md).

## Local Slurm

The `slurm` general API implementation submits jobs using the Slurm client on
the manager host. Start your controller and configure persistent accounting
through SlurmDBD so the manager can recover jobs after they leave the queue and
read terminal exit codes and timestamps.

Generate an opt-in site definition in the manager's `site_configuration_directory`.

```bash
python utilities/discover_local_slurm.py manager-config.json mylaptop partition
```

The required `queue_map` field selects how workflow queue names are sent to
Slurm, either as `--partition` or `--qos`. Discovery tries each candidate in the
selected category under the current user, using the default Slurm account or
`--account ACCOUNT`. It submits a held job, checks its assigned queue, and
confirms cancellation through accounting. It saves only successful names in
the site's required `queues` list, which the Python API, MCP, and CLI report.
Results apply to the account and resource request used for the probe. If no
queue passes, discovery leaves any existing site file intact. Move an older
site file aside or add both fields before rediscovering it.

Use repeatable `--queue` options to add submission names to the discovered
candidates when a site's public QoS names differ from its Slurm associations.
Each name is probed once.
Discovery reports the assigned QoS if Slurm rewrites a requested name and
saves the original submission name. The optional `--constraint` applies to
both the probe and later workflow jobs on that site.

Use `machine="mylaptop", api_impl="slurm"` in existing executable or batch-script
compute actions, and configure its sandbox directories and resource limits under
`mylaptop`. You can also register `slurm` under `local` alongside `exec` and any
configured `mpi` backend. Calls to a machine with multiple implementations
require an explicit `api_impl`.

Structured jobs launch through `srun`. Compatibility batch scripts provide
their own launch commands, with resource requests taken from the action.
An empty queue or account uses Slurm's defaults. Logs go to `run.log` and
`err.log` in the working directory. Use a separate working directory for
each concurrent job. Account listing uses Slurm associations.

For Globus copy-in and copy-out, put an optional `globus` object alongside
`configuration` in the site file. This format applies to every site backend.
The mapping keys under `machines` are machine names from the site configuration.
Use `aliases` to associate optional endpoint tags with collection UUIDs.

```json
{
  "globus": {
    "machines": {
      "mylaptop": [
        {
          "endpoint": "<collection UUID>",
          "filesystem_roots": ["/home/alice/slurm-work"],
          "globus_root": "/work"
        }
      ]
    }
  }
}
```

For aliases shared across sites, see [standalone Globus aliases](configuration.md#standalone-globus-aliases).

Use the configured machine name in a `GlobusTransfer` and set that side's
path type to `"filesystem"` to translate the local path. The other collection
can be supplied by UUID with its Globus-visible path. A known destination
still requires a sandbox. The personal staging collection retains its staging
root requirements. Configure the manager's transfer credentials for Globus
transfers.

The live test creates a temporary directory in the target machine's first
configured sandbox. Use `--sandbox` to select a different writable root.

```bash
python test/live/slurm/test_local_slurm_live.py manager-config.json mylaptop
```

### Verified Perlmutter GPU commands

Run these commands from the repository root on a Perlmutter login node.
The verified run used the GPU account `gen0069_g`. Substitute your own GPU
account if needed, and configure a `perlmutter` sandbox in `man_config.json`
on a filesystem visible from the compute nodes. Discovery adds the public
`regular` QoS to its candidates and saves the `gpu` constraint in the site
file. The live test uses `debug` and requests one GPU per job. [NERSC job submission guide](https://docs.nersc.gov/systems/perlmutter/running-jobs/)

```bash
python utilities/discover_local_slurm.py man_config.json perlmutter qos \
    --queue regular --account gen0069_g --constraint gpu

python test/live/slurm/test_local_slurm_live.py man_config.json perlmutter \
    --queue debug --account gen0069_g \
    --gpus-per-rank 1 --ranks-per-node 1 --poll-interval 10 --timeout 1800
```

### Verified BNL IC2 GPU commands

Run these commands from the repository root on a BNL Institutional Cluster
(IC2) login node. Configure an `ic2` sandbox on a filesystem visible from
the compute nodes. Discovery uses partition names. The verified live test
used the `csi` partition and the `csihpc` account.

```bash
python utilities/discover_local_slurm.py man_config.json ic2 partition

python test/live/slurm/test_local_slurm_live.py man_config.json ic2 \
    --queue csi --account csihpc \
    --gpus-per-rank 1 --ranks-per-node 1 --poll-interval 10 --timeout 1800
```

## SSH filesystem access and compute

Install the optional SSH dependency with `pip install '.[ssh]'` from a checkout.
The SSH backend supports remote files, sandbox validation, and explicit command
execution. The optional `ssh_exec` compute route runs jobs directly on one
host with one rank. It supports executable and Bash script submissions, job
status and exit details, and cancellation. Scheduler fields are accepted for
API compatibility. The route launches immediately on the SSH host.

Generate a site file from an SSH address:

```bash
python utilities/discover_ssh.py manager-config.json 127.0.0.1 --machine ssh-test --port 2222
```

The utility writes `ssh-ssh-test.json` in the manager config's
`site_configuration_directory`. The machine name defaults to the lowercase
address and the port defaults to 22. Use `--site-name loopback-ssh` to choose
the filename stem. The utility asks whether to test the setup. If the live
filesystem test passes and `ssh_exec` has a configured `job_state_directory`, the
utility then runs the live compute test using the same SSH connection. Both
tests require a sandbox for the machine and leave their remote test artifacts
in place.

The generated site file has this format:

```json
{
  "schema_version": 2,
  "name": "loopback-ssh",
  "configuration": {
    "api_implementation": "ssh",
    "machines": {
      "ssh-test": {
        "host": "127.0.0.1",
        "port": 2222,
        "routes": ["ssh_exec"]
      }
    }
  }
}
```

Under `implementations.ssh` in the manager config, configure the username and
optional identity file by machine name. The default username is the manager's
OS username. With an explicitly configured identity file, the SSH client tries that key.
Otherwise it tries an available SSH agent and keys in the user's SSH directory. Verify the host key and
add it to `known_hosts` before connecting. The optional `known_hosts` setting adds
entries from a separate file.

```json
{
  "implementations": {
    "ssh": {
      "ssh-test": {
        "username": "alice",
        "identity_file": "/home/alice/.ssh/id_ed25519_amsc_test"
      }
    }
  },
  "sandbox_directories": {
    "ssh-test": ["/home/alice/ssh-sandbox"]
  }
}
```

Sandbox paths are resolved on the remote host. Remote file operations use
SFTP and Linux commands including `realpath`, `file` and GNU `stat`. Local
download destinations use the manager host's sandbox rules.

Interactive passwords and key passphrases use a hidden prompt in direct Python
use. When running an MCP server with an admin socket, `list_user_queries` reports
a pending secret request and its `request_id`. Reply from the server host using
`python utilities/manager_admin.py SOCKET respond_to_ssh_password REQUEST_ID`.
The CLI prompts for the SSH secret and the admin password separately. The
ordinary MCP response tool cannot answer this request. Password-authenticated
connections use SSH keepalives. If the server drops a connection, the next
operation can prompt again.

Run the live filesystem test with an SSH target and an existing sandbox:

```bash
python test/live/ssh/test_ssh_filesystem_live.py manager-config.json ssh-test
```

To enable compute on `ssh_exec`, set `job_state_directory` on the machine
in the SSH site file, or supply it to the site generator:

```bash
python utilities/discover_ssh.py manager-config.json 127.0.0.1 \
  --machine ssh-test --port 2222 --job-state-directory /home/alice/.amsc-ssh-jobs
```

Give the generator the same `--site-name` if the machine has a custom site
filename. The state directory is an absolute path on the SSH host and may
live outside the workflow sandboxes. It must be owned by the SSH user and
protected from writes by other users. The backend can create it on first
submission. Keep it stable across
manager restarts so jobs can be recovered by submission name. The working
directory and its `run.<jobid>.log` file follow the usual sandbox rules.

The manager starts a detached Bash supervisor using Linux `setsid` and
`flock`. The SSH host needs Bash and standard Linux tools, and must allow
user processes to survive SSH disconnects.

Both `ssh_exec` and `ssh_mpi` default to `supervisor_strategy: "file"`.
For a load-balanced SSH gateway, configure a state directory shared by all
login nodes with working file locks. The supervisor refreshes a heartbeat
every two seconds. A heartbeat older than 30 seconds leaves the status
unknown until the supervisor reports again or the original node's reboot
is confirmed. Cancellation writes a request that the original supervisor
acknowledges after stopping the job's process groups on its own node.

For a hostname guaranteed to reach one SSH host, use `--unique-host` in
discovery or set `supervisor_strategy: "pid"` in its site definition. This
uses the recorded supervisor PID and host boot identity for polling and
cancellation. Use `--no-unique-host` to switch back to file supervision.
The strategy is recorded when a job is submitted, so changing it applies
to new jobs. Jobs submitted before this setting used PID supervision.

Run the standalone compute test to verify recovery across a deliberate
disconnect. It can prompt for another password when reconnecting:

```bash
python test/live/ssh/test_ssh_exec_live.py manager-config.json ssh-test
```

### MPI over SSH

Add `ssh_mpi` to the machine's `routes` in the SSH site JSON and set
`mpi_launcher` and `job_state_directory`. The optional `mpi_preamble` runs
on the SSH host before the workflow's pre-launch hook or batch script. If
your site uses environment modules, the preamble can also source the shell
initialization needed to make `module` available. A launcher name such as
`mpirun` is resolved on the SSH host using the resulting `PATH`.

```bash
python utilities/discover_ssh.py manager-config.json ssh-host.example.org \
  --machine ssh-test --job-state-directory /home/alice/.amsc-ssh-jobs \
  --mpi-launcher mpirun --mpi-preamble 'source /path/on/ssh-host/setup.sh'
```

The snippet is stored as Bash source in the site JSON. For longer preambles,
use `--mpi-preamble-file` with a local file containing the snippet. Select
`api_impl="ssh_mpi"` for compute actions on this route.
Structured jobs require `nodes=1` and pass `ranks_per_node` to the launcher,
including for one rank. Batch scripts choose their own rank count and can
use `<MPIEXEC>` for the launcher. When you supply `--mpi-launcher` and a job
state directory is configured, accepting the discovery test prompt also
verifies MPI execution and cancellation. You can also run the MPI test directly:

```bash
python test/live/ssh/test_ssh_mpi_live.py manager-config.json ssh-test
```

### Slurm over SSH

Run discovery against a Slurm login host to enable `ssh_slurm`:

```bash
python utilities/discover_ssh.py manager-config.json slurm.example.org \
  --machine remote-slurm --slurm-queue-map partition
```

Use `qos` when workflow queues map to Slurm QoS names. Add
`--slurm-queue NAME` for site-specific names and provide
`--slurm-account ACCOUNT` or `--slurm-constraint FEATURES` as needed for
the held probe jobs. Answer yes to the live-test prompt to run the queue
probes before saving. Discovery saves only queues that passed submission and
cancellation checks. If you skip testing, it saves the supplied queue names
and keeps existing names when their queue mapping and constraint are unchanged.
After successful probes, the filesystem test uses the same SSH connection.

Select `api_impl="ssh_slurm"` in workflow compute actions. The SSH login
determines the submitting user and Slurm owns the job record. The run
directory must be in the SSH machine's sandbox and accessible from the
compute nodes. Both Slurm routes retain a `submit.<uuid>.sh` file in each
run directory with the submitted Bash script and the `sbatch` arguments.

The live test checks that a compute node can read an uploaded input and
write an output that the SSH login host can read. It also verifies exit
details, recovery across reconnect, and cancellation:

```bash
python test/live/slurm/test_local_slurm_live.py manager-config.json remote-slurm \
  --api-impl ssh_slurm --queue debug --account myproject
```

#### Verified Perlmutter SSH discovery

The following command passed discovery against `perlmutter.nersc.gov` with
the NERSC GPU account `gen0069_g` and the `gpu` constraint:

```bash
python utilities/discover_ssh.py man_config.json perlmutter.nersc.gov \
  --machine perlmutter \
  --job-state-directory /global/homes/c/ckelly/agent_safe_dir/job_status \
  --slurm-queue-map qos --slurm-account gen0069_g \
  --slurm-queue regular --slurm-constraint gpu
```

After answering yes to the live-test prompt, discovery confirmed held-job
submission and cancellation for `debug`, `debug_preempt`, `holiday_gpu`,
`shared`, and `regular`. It saved those queue names in `ssh-perlmutter.json`.
The same run passed the SSH filesystem and `ssh_exec` tests. The Slurm probes
were held jobs, so this run verified scheduler access and queue acceptance.

## SPOOF

SPOOF exercises real workflow orchestration with fake remote services. Compute
and transfer submissions return synthetic IDs and normally complete after a
random one-to-three-second interval. It records submitted, completed, and
canceled events for inspection.

It does not execute commands or retain a remote filesystem. Listings, metadata,
file types, project information, and downloaded contents are illustrative.
`downloadFile()` writes placeholder contents to a checked real local destination, and
`pathType("local", ...)` uses the real local `file` command. The reference example
also creates real temporary input files and a workflow database.

SPOOF does not enforce the sandbox policy for simulated remote filesystem or
known-endpoint mutations. Its real local `downloadFile()` writes are checked
against local sandboxes and `/tmp`, with the usual `allow_unsafe` override.
It does apply personal staging/path translation rules for relevant transfers.
The blocking `uploadFileGlobus()` and `downloadFileGlobus()` helpers raise
`NotImplementedError` under SPOOF. Its simulated `globusCopy()` returns promptly
regardless of the `block_until_complete` argument.

For deterministic tests:

```python
from amscjobmanager import spoof_api

spoof_api.resetSpoofActionState(completion_delay=0)
history = spoof_api.getSpoofActionHistory()
```

Call reset before submitting the work you want to inspect. It clears fake job
and transfer records. SPOOF service state is in memory, so a persisted workflow
database alone cannot recover a SPOOF run in a different process.
