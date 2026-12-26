"""Nightly Iceberg table maintenance for a FairTier box warehouse."""

from importlib.metadata import PackageNotFoundError, version

# pyproject.toml is the one source of the version (scripts/check_version.py
# holds a release tag to it); this reads what was installed from it.
try:
    __version__ = version("iceberg-maintenance")
except PackageNotFoundError:  # running from a source tree that was never installed
    __version__ = "unknown"
