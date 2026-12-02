"""The collections in the package are the collections of the pinned monty-stac-extension commit.

``pystac_monty/collections/`` is a copy of ``examples/<id>/<id>.json`` in the
monty-stac-extension submodule. The transformers read the copy, so an installed
wheel uses the pinned collections with no network access. If this test fails
after a move of the submodule, run ``python scripts/sync_collections.py``.
"""

from __future__ import annotations

import importlib.util
from pathlib import Path

import pytest
import requests
from pystac import Collection

from pystac_monty.sources.common import MontyDataTransformer

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "sync_collections.py"

_spec = importlib.util.spec_from_file_location("sync_collections", SCRIPT)
assert _spec and _spec.loader
sync_collections = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(sync_collections)


def test_packaged_collections_match_the_pinned_spec() -> None:
    lines = sync_collections.differences(sync_collections.DEFAULT_SPEC)
    assert not lines, "the packaged collections are not current; run `python scripts/sync_collections.py`:\n" + "\n".join(lines)


def test_default_base_collection_url_is_the_packaged_copy() -> None:
    assert Path(MontyDataTransformer.base_collection_url) == sync_collections.PACKAGED


@pytest.mark.parametrize("collection_id", sorted(sync_collections.packaged_collections()))
def test_packaged_collection_loads_without_network(collection_id: str, monkeypatch: pytest.MonkeyPatch) -> None:
    def no_network(*args: object, **kwargs: object) -> None:
        raise AssertionError("a packaged collection must not be read over the network")

    monkeypatch.setattr(requests, "get", no_network)
    transformer = object.__new__(MontyDataTransformer)
    url = f"{MontyDataTransformer.base_collection_url}/{collection_id}/{collection_id}.json"
    collection = transformer._load_collection(url, collection_id)

    assert isinstance(collection, Collection)
    assert collection.id == collection_id
    assert collection.get_self_href() == f"{MontyDataTransformer.github_collection_url}/{collection_id}/{collection_id}.json"
