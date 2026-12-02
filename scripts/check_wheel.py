#!/usr/bin/env python3
"""Check that an installed pystac-monty wheel works without this checkout.

An editable install reads modules and data files from the source tree, so it
hides two kinds of packaging errors: a runtime import that is not declared, and
a data file that is not in ``package-data``. This script finds both, for the
core install and for the install with all extras:

    uv build --wheel -o dist
    uv venv /tmp/core && uv pip install --python /tmp/core/bin/python dist/*.whl
    cd /tmp && /tmp/core/bin/python -I /path/to/scripts/check_wheel.py

    uv venv /tmp/all && uv pip install --python /tmp/all/bin/python "$(ls dist/*.whl)[all]"
    cd /tmp && /tmp/all/bin/python -I /path/to/scripts/check_wheel.py --all

Run it from outside this checkout, with ``-I``, so that the source tree is not
on ``sys.path``. The ``wheel`` job in ``.github/workflows/ci.yml`` runs both.
"""

from __future__ import annotations

import argparse
import importlib
import sys
from collections.abc import Callable
from pathlib import Path

# Modules that cannot be imported without an extra, and the extra they need.
EXTRA_MODULES = {
    "pystac_monty.sources.desinventar": "desinventar",
    "pystac_monty.validators.desinventar": "desinventar",
}


def _module_names(package_dir: Path) -> list[str]:
    names = []
    for path in sorted(package_dir.rglob("*.py")):
        relative = path.relative_to(package_dir.parent).with_suffix("")
        parts = relative.parts[:-1] if relative.name == "__init__" else relative.parts
        names.append(".".join(parts))
    return names


def _expect_extra(errors: list[str], label: str, extra: str, call: Callable[[], object]) -> None:
    """Without the extras, *call* must raise an ImportError that names *extra*."""
    try:
        call()
    except ImportError as error:
        if f"pystac-monty[{extra}]" not in str(error):
            errors.append(f"{label}: ImportError does not name the extra [{extra}]: {error}")
    except Exception as error:  # noqa: BLE001
        errors.append(f"{label}: expected an ImportError for [{extra}], got {type(error).__name__}: {error}")
    else:
        errors.append(f"{label}: expected an ImportError for [{extra}], got no error")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--all", action="store_true", help="the wheel is installed with all extras")
    args = parser.parse_args()

    import pystac_monty

    package_dir = Path(pystac_monty.__file__).resolve().parent
    if "site-packages" not in package_dir.parts:
        print(f"pystac_monty is imported from {package_dir}, not from an installed wheel", file=sys.stderr)
        return 2

    errors: list[str] = []
    for name in _module_names(package_dir):
        extra = None if args.all else EXTRA_MODULES.get(name)
        if extra:
            _expect_extra(errors, f"import {name}", extra, lambda name=name: importlib.import_module(name))
            continue
        try:
            importlib.import_module(name)
        except Exception as error:  # noqa: BLE001 -- report every module, not the first error
            errors.append(f"import {name}: {type(error).__name__}: {error}")

    # Each data file that the package reads with importlib.resources.
    try:
        from pystac_monty.geo_blocks import GeoBlocks

        GeoBlocks.get_geoblocks_df()
    except Exception as error:  # noqa: BLE001
        errors.append(f"geo blocks: {type(error).__name__}: {error}")
    try:
        from pystac_monty.hazard_profiles import MontyHazardProfiles

        MontyHazardProfiles().get_profiles()
    except Exception as error:  # noqa: BLE001
        errors.append(f"hazard profiles: {type(error).__name__}: {error}")

    # Without the extras, the features that need one must say which.
    if not args.all:
        from pystac_monty import geocoding

        _expect_extra(errors, "TheirGeocoder", "http", lambda: geocoding.TheirGeocoder("https://example.org"))
        _expect_extra(
            errors,
            "WorldAdministrativeBoundariesGeocoder",
            "geocoding",
            lambda: geocoding.WorldAdministrativeBoundariesGeocoder("missing.fgb"),
        )
        _expect_extra(errors, "GAULGeocoder", "geocoding", lambda: geocoding.GAULGeocoder("missing.gpkg"))

    for line in errors:
        print(line, file=sys.stderr)
    if not errors:
        print(f"wheel OK ({'all extras' if args.all else 'core'}): {package_dir}")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
