"""Upgrade a version-1 manager JSON file and write its local site definition."""

import argparse
import json
import os
from pathlib import Path
import stat
import tempfile
from urllib.parse import urldefrag

from amscjobmanager.api_implementations.iri.configuration_models import DiscoveredImplementation
from amscjobmanager.api_implementations.local.configuration import LocalSiteConfiguration
from amscjobmanager.manager_config_models import ManagerConfig
from amscjobmanager.site_configuration import SiteConfiguration, getPackagedSiteConfigurations, loadSiteConfigurations


def writeTemporaryFile(directory: Path, prefix: str, data: bytes, *, suffix: str = ".tmp",
                       mode: int = 0o600) -> Path:
    """Write data to a unique file in directory and return its path.

    prefix and suffix are filename components. mode sets POSIX file permissions.
    Remove an incomplete file if writing or syncing it fails.
    """
    path = None
    try:
        with tempfile.NamedTemporaryFile(dir=directory, prefix=prefix, suffix=suffix, delete=False) as handle:
            path = Path(handle.name)
            handle.write(data)
            handle.flush()
            os.fchmod(handle.fileno(), mode)
            os.fsync(handle.fileno())
    except BaseException:
        if path is not None:
            path.unlink(missing_ok=True)
        raise
    return path


def upgradeManagerConfig(path: Path) -> tuple[Path, Path]:
    """Upgrade the v1 manager file at path and return (backup path, local site path).

    Validate both new documents first. A differing local.json is an error.
    Preserve the original bytes in a unique sibling backup before publishing
    either replacement. If v1 has no cache directory, use a sibling site directory.
    """
    if "~" in str(path):
        raise ValueError("Configuration paths containing '~' are not supported")
    path = path.absolute()
    original = path.read_bytes()
    legacy = json.loads(original)
    if not isinstance(legacy, dict) or type(legacy.get("schema_version", 1)) is not int or legacy.get("schema_version", 1) != 1:
        raise ValueError("Expected a version-1 manager configuration")
    if "implementations" in legacy or "site_configuration_directory" in legacy:
        raise ValueError("Expected legacy manager configuration fields")

    # Translate the old manager settings, keeping all other user settings.
    legacy.pop("schema_version", None)
    directory = legacy.pop("iri_config_cache_directory", None) or str(path.parent / "site_configurations")
    launcher = legacy.pop("local_mpi_launcher", None)
    providers = legacy.pop("iri_implementations", {})
    old_endpoints = {}
    if isinstance(providers, dict):
        for name, settings in providers.items():
            if isinstance(settings, dict):
                api_url = settings.pop("api_url", None)
                api_version = settings.pop("api_version", None)
                if api_url is not None or api_version is not None:
                    old_endpoints[name.lower()] = (api_url, api_version)
    iri = {
        "providers": providers,
        "transferapi_key_path": legacy.pop("transferapi_key_path", None),
    }
    updated = ManagerConfig.model_validate({
        **legacy, "schema_version": 2, "site_configuration_directory": directory,
        "implementations": {"iri": iri},
    })
    # Avoid silently redirecting credentials when dropping legacy API settings.
    # An unknown provider will require discovery before manager startup.
    if old_endpoints:
        sites = getPackagedSiteConfigurations() | loadSiteConfigurations(Path(directory))
        for name, (api_url, api_version) in old_endpoints.items():
            site = sites.get(name)
            if site is not None and isinstance(payload := site.configuration, DiscoveredImplementation):
                different_url = api_url is not None and (
                    not isinstance(api_url, str) or urldefrag(api_url).url.rstrip("/") != payload.api_base.rstrip("/")
                )
                if different_url or (api_version is not None and api_version != payload.api_version):
                    raise ValueError(f"Legacy API settings for {name!r} disagree with its site definition. "
                                     "Update the site JSON before upgrading.")
    site = SiteConfiguration(
        schema_version=2, name="local",
        configuration=LocalSiteConfiguration(api_implementation="local", mpi_launcher=launcher),
    )
    site_path = Path(directory) / "local.json"
    if site_path.resolve() == path.resolve():
        raise ValueError("The manager file and the local site definition must have different paths")
    site_exists = site_path.exists()
    if site_exists and SiteConfiguration.fromFile(site_path).configuration != site.configuration:
        raise ValueError(f"Existing local site definition {site_path} has different settings")

    # Stage the new files before backing up and replacing the original.
    mode = stat.S_IMODE(path.stat().st_mode)
    temporary_config = writeTemporaryFile(path.parent, f".{path.name}-",
                                          (updated.model_dump_json(indent=2) + "\n").encode(), mode=mode)
    temporary_site = None
    installed_site = False
    try:
        if not site_exists:
            site_path.parent.mkdir(parents=True, exist_ok=True)
            temporary_site = writeTemporaryFile(site_path.parent, ".local-",
                                                (site.model_dump_json(indent=2) + "\n").encode())
        if path.read_bytes() != original:
            raise ValueError("The manager configuration changed during the upgrade")
        backup = writeTemporaryFile(path.parent, f"{path.name}.v1-", original, suffix=".bak")
        if temporary_site is not None:
            # Publish only if no one has added local.json since validation.
            os.link(temporary_site, site_path)
            installed_site = True
        os.replace(temporary_config, path)
    except (OSError, ValueError):
        if installed_site:
            site_path.unlink(missing_ok=True)
        raise
    finally:
        temporary_config.unlink(missing_ok=True)
        if temporary_site is not None:
            temporary_site.unlink(missing_ok=True)
    return backup, site_path


def main(argv: list[str] | None = None) -> int:
    """Parse argv (or process arguments), upgrade the selected file, and return zero."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("config", type=Path, help="Version-1 manager configuration file")
    args = parser.parse_args(argv)
    try:
        backup, site = upgradeManagerConfig(args.config)
    except (OSError, ValueError) as exc:
        parser.error(str(exc))
    print(f"Backup: {backup}")
    print(f"Local site definition: {site}")
    print(f"Upgraded manager configuration: {args.config}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
