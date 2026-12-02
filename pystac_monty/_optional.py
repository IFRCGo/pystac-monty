"""Optional dependencies, installed with the extras of pystac-monty.

The core install has what every transformer needs. These features need an extra:

- ``http`` (``requests``): fetches over the network -- a collection from an
  http(s) ``base_collection_url``, the GDACS episode lookup of CEMS, the
  DesInventar zip download, and ``TheirGeocoder``.
- ``geocoding`` (``fiona``): the file-based geocoders.
- ``desinventar`` (``geopandas``): the DesInventar source.
- ``all``: all of the above.

A module imports an optional package with ``try``/``except ImportError`` and sets
the name to ``None`` when it is missing. The code that needs the package calls
:func:`require` first, so the user gets the name of the extra to install.
"""

from __future__ import annotations

from types import ModuleType


def missing(package: str, extra: str) -> ImportError:
    """Return the error for an optional *package* that is not installed."""
    return ImportError(f"{package} is not installed. Install it with: pip install 'pystac-monty[{extra}]'")


def require(module: ModuleType | None, package: str, extra: str) -> ModuleType:
    """Return *module*, or raise :func:`missing` if it was not imported."""
    if module is None:
        raise missing(package, extra)
    return module
