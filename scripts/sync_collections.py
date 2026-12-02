#!/usr/bin/env python3
"""Copy the collection JSON of monty-stac-extension into the package.

A transformer attaches each item to a collection, and reads that collection from
``pystac_monty/collections/<id>/<id>.json``. The files are a copy of
``examples/<id>/<id>.json`` in monty-stac-extension, at the commit that this
repository pins. The copy is in the package so that an installed wheel reads the
pinned collections, with no network access.

Run this script each time the pin moves:

    python scripts/sync_collections.py            # copy from ./monty-stac-extension
    python scripts/sync_collections.py --check    # exit 1 if the copy is not current
    python scripts/sync_collections.py --spec ../monty-stac-extension

``tests/test_packaged_collections.py`` does the same check as ``--check``.
"""

from __future__ import annotations

import argparse
import shutil
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_SPEC = ROOT / "monty-stac-extension"
PACKAGED = ROOT / "pystac_monty" / "collections"


def spec_collections(spec: Path) -> dict[str, Path]:
    """Map each collection id to its JSON file in the spec ``examples/`` directory."""
    examples = spec / "examples"
    if not examples.is_dir():
        raise FileNotFoundError(f"{examples} not found; is the monty-stac-extension submodule initialized?")
    return {d.name: d / f"{d.name}.json" for d in sorted(examples.iterdir()) if (d / f"{d.name}.json").is_file()}


def packaged_collections() -> dict[str, Path]:
    """Map each collection id to its JSON file in the package."""
    if not PACKAGED.is_dir():
        return {}
    return {d.name: d / f"{d.name}.json" for d in sorted(PACKAGED.iterdir()) if (d / f"{d.name}.json").is_file()}


def differences(spec: Path) -> list[str]:
    """Return one line for each collection that is missing, extra or different in the package."""
    wanted = spec_collections(spec)
    have = packaged_collections()
    lines = [f"missing: {cid}" for cid in wanted if cid not in have]
    lines += [f"extra: {cid}" for cid in have if cid not in wanted]
    lines += [f"different: {cid}" for cid in wanted if cid in have and wanted[cid].read_bytes() != have[cid].read_bytes()]
    return lines


def sync(spec: Path) -> None:
    wanted = spec_collections(spec)
    for cid, path in packaged_collections().items():
        if cid not in wanted:
            shutil.rmtree(path.parent)
    for cid, source in wanted.items():
        target = PACKAGED / cid / f"{cid}.json"
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source, target)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--spec", type=Path, default=DEFAULT_SPEC, help="monty-stac-extension checkout")
    parser.add_argument("--check", action="store_true", help="report differences and change nothing")
    args = parser.parse_args()

    if args.check:
        lines = differences(args.spec)
        for line in lines:
            print(line)
        return 1 if lines else 0
    sync(args.spec)
    print(f"{len(packaged_collections())} collections in {PACKAGED.relative_to(ROOT)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
