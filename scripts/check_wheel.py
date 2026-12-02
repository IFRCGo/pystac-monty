#!/usr/bin/env python3
"""Check that an installed pystac-monty wheel works without this checkout.

An editable install reads modules and data files from the source tree, so it
hides two kinds of packaging errors: a runtime import that is declared only as a
dev dependency, and a data file that is not in ``package-data``. This script
finds both. Run it with the Python of a clean venv where only the wheel is
installed, from outside this checkout, with ``-I`` so that the source tree is
not on ``sys.path``:

    uv build --wheel -o dist
    uv venv /tmp/wheel-venv
    uv pip install --python /tmp/wheel-venv/bin/python dist/*.whl
    cd /tmp && /tmp/wheel-venv/bin/python -I /path/to/scripts/check_wheel.py

The ``wheel`` job in ``.github/workflows/ci.yml`` runs it.
"""

from __future__ import annotations

import importlib
import sys
from pathlib import Path


def main() -> int:
    import pystac_monty

    package_dir = Path(pystac_monty.__file__).resolve().parent
    if "site-packages" not in package_dir.parts:
        print(f"pystac_monty is imported from {package_dir}, not from an installed wheel", file=sys.stderr)
        return 2

    errors: list[str] = []
    for path in sorted(package_dir.rglob("*.py")):
        relative = path.relative_to(package_dir.parent).with_suffix("")
        parts = relative.parts[:-1] if relative.name == "__init__" else relative.parts
        name = ".".join(parts)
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

    for line in errors:
        print(line, file=sys.stderr)
    if not errors:
        print(f"wheel OK: {package_dir}")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
