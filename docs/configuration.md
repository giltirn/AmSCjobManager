# Configuration and authentication

[Documentation home](../README.md#documentation)

## Load a configuration

Configuration is JSON validated by the Pydantic
[`ManagerConfig`](../src/amscjobmanager/manager_config_models.py) model.

```python
from amscjobmanager.manager_config import setupManager

setupManager("manager-config.json")
```

`setupManager()` accepts a validated `ManagerConfig` or a JSON filename given as
a string or `pathlib.Path`. Use `readManagerConfigFile()` to load the object
separately if you need to inspect or modify it before setup. `setupManager()`
configures the selected implementations, sets the default resource limits for
future managers, and returns `None`. For direct IRI use,
`iri.setupWorkflowAgentFromConfig(config)` returns the sandbox mapping.

Use absolute paths in configuration. Relative token, cache, or database paths
otherwise depend on the application's working directory. Paths containing `~`
are rejected, including sandbox/staging roots, credentials, cache directories,
and database/configuration filenames. There is no username or home-directory
inference on either local or remote machines.

## Example JSON

These are illustrative paths. Choose directories and endpoint IDs you control:

```json
{
  "schema_version": 2,
  "site_configuration_directory": "/home/example/.config/amscjobmanager/sites",
  "implementations": {
    "iri": {
      "providers": {
        "nersc": {
          "token_type": "globus",
          "token_path": "/home/example/.config/amscjobmanager/nersc-token.json",
          "accounts": ["MY_PROJECT"]
        }
      }
    }
  },
  "sandbox_directories": {
    "perlmutter": ["/global/cfs/cdirs/MY_PROJECT/example/workflows"],
    "local": ["/home/example/workflows"]
  },
  "globus_personal_endpoint": {
    "endpoint_uuid": "00000000-0000-0000-0000-000000000001",
    "staging_directory_globus": "/staging",
    "staging_directory_local": "/home/example/globus-staging"
  }
}
```

| Field | Required/default | Meaning |
| --- | --- | --- |
| `schema_version` | `2` | Manager configuration format. |
| `implementations.iri.providers` | Optional mapping | IRI providers and user credentials. Provider tags are normalized to lowercase. |
| `sandbox_directories` | Required mapping | Machine names to lists of permitted filesystem roots. Include `local` for local writes and Globus downloads outside staging. |
| `implementations.iri.transferapi_key_path` | Optional, `null` | Globus OAuth token cache that enables the IRI movement gateway. |
| `implementations.globus.token_path` | Optional | Direct Globus OAuth token cache. Defaults to `~/.globus/amsc-globus-transfer.json`. |
| `implementations.globus.client_id` | Optional | Globus OAuth application client ID. Defaults to the library's registered client. |
| `globus_personal_endpoint` | Optional, `null` | Personal collection and its two staging paths; needed by the blocking local file transfer helpers and certain provider fallbacks. |
| `site_configuration_directory` | Optional, `null` | User site definitions, discovery results, and optional standalone Globus aliases. Required for discovery and for a user `local.json` override. |
| `resource_limits` | Optional | Default slot counts and per-resource overrides. See below. |

For example, this section limits local compute and API actions to two shared
slots, Frontier compute to eight slots, and one Globus collection to three
transfer slots.

```json
{
  "resource_limits": {
    "default_compute": 10,
    "default_transfers": 5,
    "compute": {"local": 2, "frontier": 8},
    "transfers": {"36d521b3-c182-4071-b7d5-91db5d380d42": 3}
  }
}
```

Limits are nonnegative integers. A zero limit pauses admission to that pool.
Resource keys are case-insensitive. Use machine names for compute and collection
UUIDs for transfers. A transfer needs one slot at each distinct collection it
uses. New `WorkflowManager` and `WorkflowData` instances use the limits from the
most recent successful `setupManager(config)` call in the process. Pass an
explicit `resource_limits` object to replace that policy for one instance.
Before setup, or when the config omits `resource_limits`, the built-in defaults
are 10 compute slots per machine and five transfer slots per collection.

### Standalone Globus aliases

Put aliases that do not belong to a site in `globus_aliases.json` in the
manager's `site_configuration_directory`. The bundled file uses the same
format, a JSON object mapping alias names directly to collection UUIDs.

```json
{
  "my-data": "12782fb1-a599-4f18-b0fb-2e849681e214"
}
```

Aliases are case-insensitive. A name can appear in multiple files if its UUID
agrees in every loaded definition. The name `personal` is reserved for the manager's
staging endpoint.

### Upgrade an existing manager configuration

```bash
python utilities/upgrade_manager_config.py manager-config.json
```

The utility backs up the original bytes to a unique sibling `.bak` file,
then replaces the manager JSON in place. It writes `local.json` into the old
`iri_config_cache_directory`, or a `site_configurations/` directory next to
the manager JSON if none was configured. An existing `local.json` with
different settings stops the upgrade before the manager JSON is replaced.
The backup retains legacy provider URLs and versions. If a legacy endpoint
differs from an existing site definition, align that definition before upgrading.

### Configure local MPI

The packaged `local.json` sets `configuration.mpi_launcher` to `null`.
To enable MPI, create a `local.json` override in `site_configuration_directory`.

```json
{
  "schema_version": 2,
  "name": "local",
  "configuration": {
    "api_implementation": "local",
    "mpi_launcher": "mpiexec"
  }
}
```

You can also run `python utilities/discover_local_mpi.py manager-config.json`.
Use `--smoke-test` to check that two local processes launch before saving.
Set `mpi_launcher` to an executable name or an absolute path. This enables the `mpi`
implementation alongside `exec`. Select `api_impl="mpi"` for MPI compute stages
and `api_impl="exec"` for direct execution. MPI executable jobs invoke
`launcher -n RANKS executable arguments...`, where `RANKS` is
`ranks_per_node`, including for one rank. Local execution requires `nodes=1`.
Batch scripts submitted with `api_impl="mpi"` may use `<MPIEXEC>` as an unquoted
command word. The backend substitutes the shell-quoted launcher path, and
the script supplies its own launcher arguments.
Launcher lookup happens after pre-launch, allowing environment/module setup
there. MPI must be installed separately. Omit the setting or use `null` to
disable it; a new agent setup replaces the previous launcher setting.

Each entry in `implementations.iri.providers` has the following fields.

| Field | Required/default | Meaning |
| --- | --- | --- |
| `token_path` | Required | Globus token cache or an existing AMSC PAT JSON file. |
| `token_type` | `"globus"` | `"globus"` or `"amsc_pat"`. |
| `accounts` | Optional, `[]` | User account/project names to use alongside discovered names. Case is preserved; blank names are rejected. |

For a provider without account discovery, supply names in your user
configuration, for example:

```json
{
  "implementations": {
    "iri": {
      "providers": {
        "olcf": {
          "token_type": "amsc_pat",
          "token_path": "/home/example/.globus/olcf-pat.json",
          "accounts": ["YOUR_PROJECT"]
        }
      }
    }
  }
}
```

This fragment belongs in a full manager configuration. Account discovery, when
available, appends unique names to the configured list **in memory only**;
neither the JSON file nor the loaded configuration object is changed. If
discovery fails, existing configured/discovered names remain usable. If there
are no names, the exception explains which `accounts` field to populate.
Configured names do not grant account access or provide project IDs for
allocation queries. Names are listed unchanged, including on Perlmutter.
Perlmutter compute submission adds `_g` internally when `gpus_per_rank>0` and
the account lacks that suffix; `gpus_per_rank=0` requires an account without `_g`.

OLCF's packaged definition sets `supports_account_discovery` to `false`, so it
uses your account names without requesting `account/projects`. Other providers
default to discovery being supported. As with other packaged settings, an older
user cache can override this flag; explicitly configured accounts still work
when discovery is attempted and fails.

`globus_personal_endpoint` requires all three fields shown above. The staging
paths must refer to **the same physical directory**, one in the collection's
namespace and one accessible to the manager's OS. The configured staging root
grants permission to write there; it need not be a sandbox directory.

The workflow database filename, polling frequency, and workflow concurrency limit
are arguments to `WorkflowManager`, not fields in this JSON file.

## Authentication

With `token_type="globus"`, the library loads a stored refresh token or performs
an interactive Globus login, then saves updated token information. Use writable,
private token-file locations with existing parent directories. The account must
also have facility access, an eligible allocation, and permission to use the
requested filesystem or collection. Authentication alone does not grant those
permissions.

With `token_type="amsc_pat"`, supply the JSON credential produced by the AMSC PAT
generator. It contains string fields `project`, `description`, `token_id`, and
`token`. The library validates and loads this file; it does not modify or refresh
it. Configure the same PAT for multiple providers only when that credential is
valid for each provider.

Compute/filesystem authentication and transfer authentication are separate. The
transfer token file stores credentials for both the IRI movement service and
the Globus Transfer service. Direct Globus credentials support transfer lookup
by label and cancellation. Collection data access may require additional Globus
consent; the transfer login requests scopes for configured collection routes.

A linked facility identity may still need authentication within this
application's Globus session. Direct Globus operations recognize 401/403
responses containing `authorization_parameters`, open a new interactive login
flow with the requested identity/domain/MFA/policy requirements, save both
replacement token sets, and retry the operation once. The authorization URL
requests the appropriate identity; deleting a token file alone does not ensure
that identity is used. Ordinary permission errors do not trigger this flow,
and a repeated challenge propagates. Preauthorize interactively before using
collections in an unattended manager; session expiry can require another login.

Protect credential files and exclude them from version control. They contain
usable secrets.

## When setup performs requests

For built-in or cached providers, setup registers credentials and paths without
immediately authenticating every remote client. The first operation using a
provider authenticates its client; client retrieval and ordinary reads do not
validate sandbox directories. Filesystem sandbox checks synchronously validate
outstanding directories on that machine before checking path membership,
including paths then rejected. Globus checks validate before authorizing a
matching root. Other machines sharing the client are not probed. Both local and
remote registration defer directory probes, including during setup and admin
addition. A missing sandbox can prompt for permission to create it; a failed
validation remains outstanding for retry. Concurrent checks for the same machine
wait for validation, while other machines can proceed.

Fresh discovery must authenticate to query a provider and may ask for machine
names and mount roots. Complete that setup interactively before starting an
unattended manager. A cached definition can be loaded without discovery prompts.

Sandbox entries for machines outside the configured providers are ignored. Check
the configured machine names rather than assuming that every JSON entry was
registered for use.

## Provider discovery

The packaged provider definitions are JSON files in
[`site_configurations/`](../src/amscjobmanager/site_configurations/).
These defaults are loaded automatically, including in installed distributions.
To configure another provider, add its credentials under
`implementations.iri.providers` and supply a site JSON file. Alternatively,
run `utilities/discover_iri.py` with `--api-url` and `--api-version` to create
the file. Fresh compute/filesystem discovery requires IRI API v2.
It discovers topology; queues and Globus filesystem routes are not discovered.
Transfers therefore require suitable route configuration in addition to an
IRI-discovered machine.

Discovery writes `<provider>.json` in the cache directory and registers the
result for the process. All configured cache entries are loaded before lazy
client setup. Invalid or mismatched caches raise errors rather than silently
being replaced.

Packaged definitions and new discovery caches use the same version-2 site configuration format.

```json
{
  "schema_version": 2,
  "name": "example",
  "configuration": {
    "api_implementation": "iri",
    "api_base": "https://example.org/api/v2",
    "api_version": 2,
    "status_resources_supports_filters": true,
    "machines": {},
    "filesystems": {}
  },
  "metadata": {}
}
```

The filename must match the definition name (`example.json`). The
`configuration.api_implementation` field identifies the payload schema. For an IRI
definition, `name` is also the provider tag. Existing version-1 IRI caches
with an `implementation` field and version-2 files with a top-level discriminator
still load. Fresh discovery writes the discriminator inside `configuration`.

Packaged defaults load first. Entries in `site_configuration_directory` override providers
with the same name, including their API URL and version. An override replaces
the **entire** definition, rather than merging fields. Machines removed from the
replacement also disappear from that provider's machine index. A sparse
discovered cache can therefore remove packaged queues, authentication settings,
and filesystem/Globus routes; include all settings needed by your provider.
Invalid overrides raise errors rather than falling back to packaged defaults.
After applying the overrides, each machine name can belong to only one IRI provider.

Discovery writes only to the user cache; it does not modify packaged defaults.
Loading definitions does not authenticate or query remote APIs.

Setup reads the site directory once and passes the validated definitions to
the backends. Local setup applies the launcher from `local.json`. IRI setup
requires a site definition for each provider in `implementations.iri.providers`.
In SPOOF mode, configured routes are visible without
authenticating or requesting live discovery.

### Machine-specific compute argument preparation

An optional string at
`configuration.machines.<machine>.prepare_compute_arguments` contains trusted
Python code executed before `executeJob` or `executeBatchJobCompat` performs
path checks or submits a job. Missing, `null`, or empty code leaves the job
arguments unchanged. Syntax is checked when loading the definition, without
executing the code.

The snippet receives `machine` (normalized lowercase name) and `job_args` (a
deep copy of the submission parameters, excluding `machine` and `allow_unsafe`).
Modify existing dictionary values in place; no return value is required. Common
keys include `account`, `nodes`, `ranks_per_node`, `gpus_per_rank`, `time`
(seconds as a string), `queue`, `job_run_dir`, `exclusive`, and `name`.
Executable submissions also supply `executable`, `arguments`, `pre_launch`, and
`post_launch`; compatibility submissions supply `script_body`. Changes do not
mutate caller arguments. Each invocation gets a fresh namespace, and exceptions
propagate before submission. Local targets do not run machine snippets.

The packaged Perlmutter snippet is stored as a JSON string with escaped newlines;
its Python body is:

```python
account = job_args["account"]
if job_args["gpus_per_rank"] == 0:
    if account.endswith("_g"):
        raise ValueError("Perlmutter CPU jobs require an account without '_g'")
elif job_args["gpus_per_rank"] > 0:
    if not account.endswith("_g"):
        job_args["account"] = account + "_g"
```

These snippets execute through `exec` in the manager process with its permissions;
they are trusted configuration, not sandboxed code. This applies equally to
packaged definitions and user-cache overrides. Cache overrides replace the
entire implementation, so an older `nersc.json` can remove this policy: copy the
snippet into its Perlmutter machine entry or use the packaged definition.

To discover a selected provider from the command line, put its credentials in
the manager configuration and run:

```bash
python utilities/discover_iri.py manager-config.json olcf \
    --api-url https://amsc-moderate.s3m.olcf.ornl.gov/api/v2 \
    --api-version 2 --refresh
```

The `olcf` entry supplies `token_path` and `token_type` (use `"amsc_pat"` for
PAT JSON). `--api-url` and `--api-version` can be omitted when configured;
`--cache-directory` optionally overrides `site_configuration_directory`.
Overrides do not rewrite the configuration. Without `--refresh`, existing
cached discovery is reused. Run fresh discovery in a terminal so you can answer
machine-name and filesystem-root prompts. The utility does not initialize other
providers or submit jobs.

To refresh a provider after setup:

```python
from amscjobmanager.api_implementations import iri

definition = iri.discoverImplementation("my_provider", refresh=True)
```

Review changes to machine names, filesystem mounts, and configured sandboxes
before continuing existing workflows.

## Local-only configuration

Local execution needs no remote credentials.

```json
{
  "schema_version": 2,
  "sandbox_directories": {"local": ["/home/example/workflows"]}
}
```

Pre-create the directory. See [implementations](implementations.md) for the
current limits of local execution and cancellation.
