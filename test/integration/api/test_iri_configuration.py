"""Offline coverage of packaged defaults and user configuration precedence."""

import json
import tempfile
import unittest
from importlib.resources import files
from pathlib import Path
from types import ModuleType
from typing import Literal
from unittest.mock import patch

from pydantic import ValidationError

from amscjobmanager import api_general, globals as manager_globals, globus, local_api, site_configuration
from amscjobmanager.api_implementations import spoof
from amscjobmanager.api_implementations.registry import BackendSetup, machine_backends, registerMachineBackend
from amscjobmanager.api_implementations.iri import config, discovery, state
from amscjobmanager.api_implementations.iri.configuration_models import DiscoveredImplementation
from amscjobmanager.api_implementations.local_slurm.configuration import LocalSlurmSiteConfiguration
from amscjobmanager.manager_config import setupManager
from amscjobmanager.manager_config_models import ManagerConfig
from amscjobmanager.site_configuration import SiteConfiguration, SiteConfigurationPayload, registerSiteConfigurationSchema


class IRIConfigurationTests(unittest.TestCase):
    def setUp(self):
        for registry in (config.IRI_IMPLEMENTATIONS, config.MACHINE_IMPLEMENTATIONS):
            registry_patch = patch.dict(registry)
            registry_patch.start()
            self.addCleanup(registry_patch.stop)
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.directory = Path(directory.name)
        # A deliberately sparse v2 replacement must not inherit v1 routes/scopes.
        self.replacement = {
            "schema_version": 2, "name": "nersc",
            "configuration": {
                "api_implementation": "iri",
                "api_base": "https://replacement.example/api/v2", "api_version": 2,
                "status_resources_supports_filters": False,
                "machines": {"replacement": {"iriapi_resource_id": "new-id"}},
            },
        }
        self.path = self.directory / "nersc.json"
        self.path.write_text(json.dumps(self.replacement))

    def test_packaged_defaults_preserve_operational_settings(self):
        """Load packaged JSON with the shared schema and retain routing/auth fields."""
        for name in ("nersc", "alcf", "olcf"):
            resource = files("amscjobmanager").joinpath("site_configurations", f"{name}.json")
            definition = SiteConfiguration.fromFile(resource).configuration.model_dump(exclude={"api_implementation"})
            self.assertEqual(json.loads(resource.read_text())["schema_version"], 2)
            self.assertEqual(config.IRI_IMPLEMENTATIONS[name], definition)
        nersc = config.IRI_IMPLEMENTATIONS["nersc"]
        alcf = config.IRI_IMPLEMENTATIONS["alcf"]
        self.assertEqual(nersc["machines"]["perlmutter"]["launcher"], "srun")
        self.assertIsInstance(nersc["machines"]["perlmutter"]["queues"][0], tuple)
        self.assertTrue(set(nersc["required_scopes"]))
        self.assertEqual(alcf["unsupported_filesystem_operations"]["downloadFile"], "globus")
        self.assertEqual(alcf["session_policy"], "a128e981-c9a5-417a-97ab-8571c9831bff")
        self.assertEqual(alcf["machines"]["aurora"]["custom_attributes"], {"filesystems": "flare"})

    def test_manager_provider_settings_reject_site_fields(self):
        """Reject API endpoints and versions in credentials before attempting setup."""
        for key, value in (("api_url", "https://example.org/api/v2"), ("api_version", 2)):
            with self.subTest(key=key), self.assertRaisesRegex(ValidationError, key):
                ManagerConfig.model_validate({
                    "sandbox_directories": {},
                    "implementations": {"iri": {"providers": {"nersc": {"token_path": "unused", key: value}}}},
                })

    def test_cache_replaces_whole_definition_and_machine_index_in_place(self):
        """User entries override URL/version and remove obsolete packaged mappings."""
        definitions = config.IRI_IMPLEMENTATIONS
        machines = config.MACHINE_IMPLEMENTATIONS
        with patch.object(state, "setupImplementationClient", side_effect=AssertionError("Authentication attempted")), patch("httpx.Client.request", side_effect=AssertionError("Network request attempted")):
            discovery.loadCachedImplementations(self.directory)
        self.assertIs(definitions, config.IRI_IMPLEMENTATIONS)
        self.assertIs(machines, config.MACHINE_IMPLEMENTATIONS)
        self.assertEqual(definitions["nersc"]["api_version"], 2)
        self.assertEqual(definitions["nersc"]["api_base"], self.replacement["configuration"]["api_base"])
        self.assertNotIn("required_scopes", definitions["nersc"])
        self.assertEqual(definitions["nersc"]["filesystems"], {})
        self.assertNotIn("perlmutter", machines)
        self.assertNotIn("perlmutter_login", machines)
        self.assertEqual(machines["replacement"], "nersc")
        self.assertEqual(machines["aurora"], "alcf")

    def test_single_provider_and_discovery_cache_hit_use_cached_url_and_version(self):
        """Direct cache/discovery calls honor overrides without defaults or prompts."""
        with patch("builtins.input", side_effect=AssertionError("Unexpected prompt")), patch.object(discovery, "_query_implementation_configuration", side_effect=AssertionError("Fresh discovery attempted")):
            result = discovery.discoverImplementation("nersc", cache_directory=self.directory)
            self.assertEqual(result["api_version"], 2)
            self.assertEqual(discovery.loadCachedImplementation("nersc", cache_directory=self.directory), result)

    def test_explicit_connection_constraints_reject_conflicting_cache(self):
        """Explicit URL/version conflicts fail without changing registered defaults."""
        original = config.IRI_IMPLEMENTATIONS["nersc"]
        with self.assertRaisesRegex(ValueError, "different implementation or API URL"):
            discovery.loadCachedImplementation("nersc", original["api_base"], self.directory)
        with self.assertRaisesRegex(ValueError, "API version"):
            discovery.discoverImplementation("nersc", cache_directory=self.directory, api_version=1)
        self.assertIs(config.IRI_IMPLEMENTATIONS["nersc"], original)
        discovery.loadCachedImplementations(self.directory)
        with self.assertRaisesRegex(ValueError, "API version"):
            discovery.loadCachedImplementation("nersc", cache_directory=self.directory, api_version=1)

    def test_new_provider_can_be_loaded_alongside_defaults(self):
        """Additional user providers register without removing unrelated defaults."""
        self.path.unlink()
        self.replacement["name"] = "new-provider"
        (self.directory / "new-provider.json").write_text(json.dumps(self.replacement))
        discovery.loadCachedImplementations(self.directory)
        self.assertIn("nersc", config.IRI_IMPLEMENTATIONS)
        self.assertEqual(config.MACHINE_IMPLEMENTATIONS["replacement"], "new-provider")

    def test_invalid_files_fail_without_falling_back(self):
        """Malformed JSON, invalid schema, API roots and filenames fail."""
        original = config.IRI_IMPLEMENTATIONS["nersc"]
        cases = ["{", "{}", json.dumps({**self.replacement, "schema_version": 99}),
                 json.dumps({**self.replacement, "name": "another"}),
                 json.dumps({**self.replacement, "configuration": {
                     **self.replacement["configuration"], "api_implementation": "slurm",
                 }}),
                 json.dumps({**self.replacement, "configuration": {
                     **self.replacement["configuration"], "api_base": "not-an-http-url",
                 }}),
                 json.dumps({**self.replacement, "configuration": {
                     key: value for key, value in self.replacement["configuration"].items() if key != "api_base"
                 }})]
        for contents in cases:
            with self.subTest(contents=contents):
                self.path.write_text(contents)
                with self.assertRaisesRegex(ValueError, "nersc.json"):
                    discovery.loadCachedImplementations(self.directory)
                self.assertIs(config.IRI_IMPLEMENTATIONS["nersc"], original)

    def test_machine_conflict_does_not_partially_replace_definition(self):
        """An override cannot take a machine owned by another implementation."""
        original = config.IRI_IMPLEMENTATIONS["nersc"]
        self.replacement["configuration"]["machines"]["aurora"] = {"iriapi_resource_id": "conflict"}
        self.path.write_text(json.dumps(self.replacement))
        with self.assertRaisesRegex(ValueError, "already belongs"):
            discovery.loadCachedImplementations(self.directory)
        self.assertIs(config.IRI_IMPLEMENTATIONS["nersc"], original)
        self.assertEqual(config.MACHINE_IMPLEMENTATIONS["perlmutter"], "nersc")

    def test_discovery_conflict_does_not_replace_cache(self):
        """Keep the old site definition and cache when refreshed routes collide."""
        original = config.IRI_IMPLEMENTATIONS["olcf"]
        cache_path = self.directory / "olcf.json"
        cache_path.write_text("previous cache")
        api_base = "https://replacement.example/api/v2"
        discovered = {**original, "api_base": api_base,
                      "machines": {"aurora": {"iriapi_resource_id": "conflict"}}}
        with patch.object(discovery, "_query_implementation_configuration", return_value=(discovered, {})):
            with self.assertRaisesRegex(ValueError, "already belongs"):
                discovery.discoverImplementation("olcf", api_base, self.directory, refresh=True)
        self.assertEqual(cache_path.read_text(), "previous cache")
        self.assertIs(config.IRI_IMPLEMENTATIONS["olcf"], original)

    def test_missing_cache_directory_keeps_packaged_defaults(self):
        """A missing user cache leaves the packaged implementations available."""
        discovery.loadCachedImplementations(self.directory / "missing")
        self.assertEqual(config.MACHINE_IMPLEMENTATIONS["perlmutter"], "nersc")
        self.assertEqual(config.MACHINE_IMPLEMENTATIONS["aurora"], "alcf")

    def test_common_setup_loads_each_site_once_and_skips_iri_in_spoof(self):
        """Check real and simulated startup with one IRI override and a local launcher."""
        local_path = self.directory / "local.json"
        local_path.write_text(json.dumps({
            "schema_version": 2, "name": "local",
            "configuration": {"api_implementation": "local", "mpi_launcher": "mpiexec"},
        }))
        # A standalone alias can be used in a normal site mapping.
        user_collection = "3c99c2ce-fbea-47ac-a94e-c2aa57949f66"
        bnl_collection = "12782fb1-a599-4f18-b0fb-2e849681e214"
        (self.directory / "globus_aliases.json").write_text(json.dumps({"fixture-data": user_collection, "BNL": bnl_collection}))
        self.replacement["globus"] = {"machines": {"replacement": [
            {"endpoint": "fixture-data", "filesystem_roots": ["/data"], "globus_root": "/export"},
        ]}}
        self.path.write_text(json.dumps(self.replacement))
        manager_config = ManagerConfig(
            site_configuration_directory=str(self.directory),
            implementations={"iri": {"providers": {"nersc": {
                "token_path": "unused",
            }}}},
            sandbox_directories={"replacement": ["/unused"]},
        )
        for simulate in (False, True):
            with self.subTest(simulate=simulate), patch.object(manager_globals, "spoof_enabled", simulate), \
                 patch.object(manager_globals, "remote_workdir", None), patch.object(local_api, "_mpi_launcher", None), \
                 patch.object(spoof, "_configured_machines", ()), patch.object(state, "_close_compute_clients"), \
                 patch.object(globus, "_machine_routes", None), patch.dict(globus.special_globus_endpoints), \
                 patch.object(state, "_configuration_cache_directory", None), \
                 patch.object(state, "_transfer_token_path", None), \
                 patch.dict(state._implementation_credentials, {}, clear=True), \
                 patch.dict(state._implementation_accounts, {}, clear=True), patch.dict(state.tokens), \
                 patch.object(SiteConfiguration, "fromFile", wraps=SiteConfiguration.fromFile) as read, \
                 patch.object(discovery, "discoverImplementation", side_effect=AssertionError("Discovery attempted")), \
                 patch.object(state, "setupImplementationClient", side_effect=AssertionError("Authentication attempted")):
                setupManager(manager_config)
                self.assertEqual(manager_globals.getSandboxDirs(), {"replacement": ["/unused"]})
                self.assertCountEqual([call.args[0] for call in read.call_args_list], [local_path, self.path])
                self.assertEqual(globus.replaceSpecialGlobusEndpoint("BNL"), bnl_collection)
                self.assertEqual(globus._resolve_transfer_path("replacement", "/data/input", "filesystem"),
                                 (user_collection, "/export/input"))
                self.assertEqual(api_general.getMachineImplementations("local"), ["exec", "mpi"])
                self.assertEqual(api_general.getMachineImplementations("replacement"), ["iri"])
                self.assertIn("replacement", api_general.getKnownMachines())
                self.assertEqual(state.getConfiguredImplementations(), () if simulate else ("nersc",))

        # IRI publishes later discoveries directly to the live route lookup.
        definition = config.IRI_IMPLEMENTATIONS["nersc"]
        config.registerImplementation("nersc", {**definition, "machines": {"after-setup": {}}})
        self.assertEqual(api_general.getMachineImplementations("after-setup"), ["iri"])
        self.assertEqual(api_general.getMachineImplementations("replacement"), [])

    def test_common_setup_rejects_invalid_sites_before_changing_routes(self):
        """An invalid file or conflicting provider route preserves the current setup."""
        current_routes = config.MACHINE_IMPLEMENTATIONS.copy()
        local_path = self.directory / "local.json"
        local_path.write_text(json.dumps({
            "schema_version": 2, "name": "local",
            "configuration": {"api_implementation": "local", "mpi_launcher": "new-launcher"},
        }))
        manager_config = ManagerConfig(site_configuration_directory=str(self.directory), sandbox_directories={})
        with patch.object(local_api, "_mpi_launcher", "current-launcher"):
            self.path.write_text("{")
            with self.assertRaisesRegex(ValueError, "nersc.json"):
                setupManager(manager_config)
            self.replacement["configuration"]["machines"]["aurora"] = {"iriapi_resource_id": "conflict"}
            self.path.write_text(json.dumps(self.replacement))
            with self.assertRaisesRegex(ValueError, "already belongs"):
                setupManager(manager_config)
            self.assertEqual(config.MACHINE_IMPLEMENTATIONS, current_routes)
            self.assertEqual(local_api.getMPILauncher(), "current-launcher")

    def test_legacy_cache_is_read_without_rewriting(self):
        """Load both earlier envelopes and preserve their metadata and source files."""
        payload = {key: value for key, value in self.replacement["configuration"].items()
                   if key != "api_implementation"}
        for envelope in ({"schema_version": 1, "implementation": "nersc"},
                         {"schema_version": 2, "name": "nersc", "api_implementation": "iri"}):
            with self.subTest(version=envelope["schema_version"]):
                legacy = {**envelope, "configuration": payload, "metadata": {"source": "discovery"}}
                self.path.write_text(json.dumps(legacy))
                entry = SiteConfiguration.fromFile(self.path)
                self.assertEqual((entry.schema_version, entry.name, entry.configuration.api_implementation),
                                 (2, "nersc", "iri"))
                self.assertEqual(entry.metadata, legacy["metadata"])
                discovery.loadCachedImplementations(self.directory)
                self.assertEqual(config.MACHINE_IMPLEMENTATIONS["replacement"], "nersc")
                self.assertEqual(json.loads(self.path.read_text()), legacy)

    def test_registered_payloads_load_through_one_site_model(self):
        """Load and round-trip each payload by tag after adding another schema."""
        registry = site_configuration._site_configuration_schema
        with patch.dict(registry.schemas), patch.object(registry, "adapter", registry.adapter):
            @registerSiteConfigurationSchema
            class FixtureConfiguration(SiteConfigurationPayload):
                api_implementation: Literal["fixture"]
                launcher: str

            fixture = {"schema_version": 2, "name": "fixture",
                       "configuration": {"api_implementation": "fixture", "launcher": "/bin/true"}}
            slurm = {"schema_version": 2, "name": "local-slurm",
                     "configuration": {"api_implementation": "local_slurm", "machine": "mylaptop",
                                       "queue_map": "partition", "queues": ["local"]}}
            (self.directory / "fixture.json").write_text(json.dumps(fixture))
            (self.directory / "local-slurm.json").write_text(json.dumps(slurm))
            loaded = site_configuration.loadSiteConfigurations(self.directory)
            self.assertIsInstance(loaded["nersc"].configuration, DiscoveredImplementation)
            self.assertIsInstance(loaded["fixture"].configuration, FixtureConfiguration)
            self.assertIsInstance(loaded["local-slurm"].configuration, LocalSlurmSiteConfiguration)
            self.assertEqual(loaded["fixture"].model_dump(exclude_defaults=True), fixture)
            self.assertEqual(loaded["local-slurm"].model_dump(exclude_defaults=True), slurm)
            schema = SiteConfiguration.model_json_schema()["properties"]["configuration"]
            self.assertEqual(set(schema["discriminator"]["mapping"]), {"iri", "local", "local_slurm", "ssh", "fixture"})
            discovery.loadCachedImplementations(self.directory)
            self.assertNotIn("fixture", config.IRI_IMPLEMENTATIONS)
            self.assertNotIn("local-slurm", config.IRI_IMPLEMENTATIONS)

    def test_registered_backend_initializes_and_supplies_routes(self):
        """Add a schema and backend, exercise its site setup, and reject a route collision."""
        registry = site_configuration._site_configuration_schema
        module = ModuleType("fixture_backend")
        module.getMachineQueues = lambda machine: [("fixture", machine)]

        class FixtureBackend:
            """Stand-in machine backend that advertises a configurable route on local."""

            route = "fixture"
            received = None

            def initializeBackend(self, sites: dict[str, SiteConfiguration], setup: BackendSetup) -> list[str]:
                """Capture named site inputs and the setup context. Advertise local."""
                self.received = (sites, setup)
                return ["local"]

            def getKnownMachines(self) -> list[str]:
                """Return the fixture's configured machine name."""
                return ["local"]

            def getMachineBackends(self, machine: str) -> dict[str, ModuleType]:
                """Return the configured fixture operation module for lowercase local."""
                return {self.route: module} if machine == "local" else {}

        with patch.dict(registry.schemas), patch.object(registry, "adapter", registry.adapter), \
             patch.dict(machine_backends), patch.object(manager_globals, "remote_workdir", None), \
             patch.object(globus, "initializeGlobus"), patch.object(state, "initializeIRI"):
            @registerSiteConfigurationSchema
            class FixtureConfiguration(SiteConfigurationPayload):
                api_implementation: Literal["fixture"]

            fixture = FixtureBackend()
            registerMachineBackend("fixture", fixture)
            (self.directory / "fixture.json").write_text(json.dumps({
                "schema_version": 2, "name": "fixture", "configuration": {"api_implementation": "fixture"},
            }))
            manager_config = ManagerConfig(site_configuration_directory=str(self.directory), sandbox_directories={})
            setupManager(manager_config)
            sites, setup = fixture.received
            self.assertEqual(list(sites), ["fixture"])
            self.assertIsInstance(sites["fixture"].configuration, FixtureConfiguration)
            self.assertIs(setup.config, manager_config)
            self.assertEqual(api_general.getMachineQueues("LOCAL", api_impl="fixture"), [("fixture", "local")])
            self.assertIn("exec", api_general.getMachineImplementations("local"))

            fixture.route = "exec"
            with self.assertRaisesRegex(api_general.MachineRouteError, "Duplicate.*local.*exec"):
                setupManager(manager_config)

    def test_bulk_overrides_validate_the_final_machine_index(self):
        """Move a machine between two overrides regardless of filename order."""
        alcf_override = {
            **self.replacement, "name": "alcf",
            "configuration": {
                **self.replacement["configuration"],
                "machines": {"perlmutter": {"iriapi_resource_id": "relocated"}},
            },
        }
        (self.directory / "alcf.json").write_text(json.dumps(alcf_override))
        discovery.loadCachedImplementations(self.directory)
        self.assertEqual(config.MACHINE_IMPLEMENTATIONS["perlmutter"], "alcf")
        self.assertEqual(config.MACHINE_IMPLEMENTATIONS["replacement"], "nersc")
        self.assertNotIn("aurora", config.MACHINE_IMPLEMENTATIONS)


if __name__ == "__main__":
    unittest.main()
