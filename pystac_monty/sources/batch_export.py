"""Run existing Monty transformers and write static STAC via :mod:`pystac_monty.exporter`.

This is a thin developer harness for exercising a transformer over a local input file
and writing the resulting static STAC. Source extraction/ingestion is owned by
``montandon-etl``; keep this module simple and avoid re-implementing that logic here.
Most sources expect a single native payload file; GDACS expects a pre-built
:class:`~pystac_monty.sources.common.GdacsDataSourceType` bundle JSON (see
:func:`load_gdacs_data_source_from_bundle`).
"""

from __future__ import annotations

import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

from pystac import Item
from pystac.provider import Provider, ProviderRole

from pystac_monty.exporter import BatchExportConfig, export_collected_items, log_batch_role_counts
from pystac_monty.geocoding import MockGeocoder, MontyGeoCoder
from pystac_monty.sources.common import (
    DataType,
    File,
    GdacsDataSourceType,
    GdacsEpisodes,
    GenericDataSource,
    Memory,
    MontyDataTransformer,
    PDCDataSourceType,
)


def file_generic_data_source(input_path: Path, source_url: str | None = None) -> GenericDataSource:
    path = input_path.resolve()
    return GenericDataSource(
        source_url=source_url or path.as_uri(),
        input_data=File(path=str(path), data_type=DataType.FILE),
    )


def _resolve_file_path(path: str, base_dir: Path) -> str:
    file_path = Path(path)
    if file_path.is_absolute():
        return str(file_path)
    return str((base_dir / file_path).resolve())


def _gdacs_file_input(path: str, base_dir: Path) -> File:
    return File(path=_resolve_file_path(path, base_dir), data_type=DataType.FILE)


def _gdacs_episode_from_dict(data: dict[str, Any], base_dir: Path) -> GdacsEpisodes:
    input_data = data["data"]["input_data"]
    return GdacsEpisodes(
        type=data["type"],
        hazard_type=data.get("hazard_type"),
        data=GenericDataSource(
            source_url=data["data"]["source_url"],
            input_data=_gdacs_file_input(input_data["path"], base_dir),
        ),
    )


def load_gdacs_data_source_from_bundle(bundle_path: Path) -> Any:
    """Load a :class:`~pystac_monty.sources.gdacs.GDACSDataSource` from a bundle JSON file.

    *bundle_path* must contain a serialized :class:`~pystac_monty.sources.common.GdacsDataSourceType`
    document. Relative ``path`` values are resolved against the bundle directory.
    Bundle assembly belongs in ``montandon-etl``; this loader only wires files into the transformer.
    """
    from pystac_monty.sources.gdacs import GDACSDataSource

    base_dir = bundle_path.parent
    raw = json.loads(bundle_path.read_text(encoding="utf-8"))
    episodes: list[tuple[GdacsEpisodes, GdacsEpisodes, GdacsEpisodes | None]] = []
    for episode_event, episode_geometry, episode_impact in raw["episodes"]:
        episodes.append(
            (
                _gdacs_episode_from_dict(episode_event, base_dir),
                _gdacs_episode_from_dict(episode_geometry, base_dir),
                _gdacs_episode_from_dict(episode_impact, base_dir) if episode_impact is not None else None,
            )
        )
    return GDACSDataSource(
        data=GdacsDataSourceType(
            source_url=raw["source_url"],
            event_data=_gdacs_file_input(raw["event_data"]["path"], base_dir),
            episodes=episodes,
        )
    )


def use_local_collection_examples() -> None:
    """Do nothing. The transformers read the collections from the package by default.

    Kept because callers (the CEMS and Charter exporters, and the example checker of
    monty-stac-extension) still call or replace it. A caller that wants another
    collection directory sets ``MontyDataTransformer.base_collection_url``.
    """


def default_batch_geocoder() -> MontyGeoCoder:
    """Test-oriented geocoder; swap for a real :class:`~pystac_monty.geocoding.MontyGeoCoder` in production."""
    return MockGeocoder()


def collect_transformer_items(transformer: MontyDataTransformer[Any]) -> list[Item]:
    use_local_collection_examples()
    return list(transformer.get_stac_items())


def export_transformer_items(
    *,
    items: list[Item],
    source_slug: str,
    provider: Provider,
    output_dir: Path,
    emit_empty_response_collection: bool = False,
) -> tuple[int, int, int, int]:
    config = BatchExportConfig(
        source_slug=source_slug,
        provider=provider,
        emit_empty_response_collection=emit_empty_response_collection,
    )
    counts = export_collected_items(config, items, output_dir)
    log_batch_role_counts(*counts)
    return counts


def iter_glide_stac_items(input_path: Path) -> list[Item]:
    from pystac_monty.sources.glide import GlideDataSource, GlideTransformer

    data_source = GlideDataSource(data=file_generic_data_source(input_path))
    return collect_transformer_items(GlideTransformer(data_source, default_batch_geocoder()))


def convert_glide(input_path: Path, output_dir: Path) -> None:
    """Export GLIDE data. *input_path*: GLIDE ``jsonglideset`` API JSON file."""
    export_transformer_items(
        items=iter_glide_stac_items(input_path),
        source_slug="glide",
        provider=Provider(name="GLIDE", roles=[ProviderRole.PRODUCER], url="https://www.glidenumber.net/"),
        output_dir=output_dir,
    )


def iter_gfd_stac_items(input_path: Path) -> list[Item]:
    from pystac_monty.sources.gfd import GFDDataSource, GFDTransformer

    data_source = GFDDataSource(data=file_generic_data_source(input_path))
    return collect_transformer_items(GFDTransformer(data_source, default_batch_geocoder()))


def convert_gfd(input_path: Path, output_dir: Path) -> None:
    """Export Global Flood Database data. *input_path*: JSON array of GFD event records."""
    export_transformer_items(
        items=iter_gfd_stac_items(input_path),
        source_slug="gfd",
        provider=Provider(
            name="Global Flood Database", roles=[ProviderRole.PRODUCER], url="https://global-flood-database.cloudtostreet.info/"
        ),
        output_dir=output_dir,
    )


# The public endpoints of the two IDMC products. The transformers write this URL in
# the `via` link and in the `source` asset, so a file URI would make the output
# depend on the place of the input file.
GIDD_SOURCE_URL = "https://helix-tools-api.idmcdb.org/external-api/gidd/disaggregations/disaggregation-geojson/"
IDU_SOURCE_URL = "https://helix-tools-api.idmcdb.org/external-api/idus/all/"
_IDMC_PROVIDER = Provider(
    name="Internal Displacement Monitoring Centre (IDMC)",
    roles=[ProviderRole.PRODUCER],
    url="https://www.internal-displacement.org/",
)


def iter_gidd_stac_items(input_path: Path) -> list[Item]:
    from pystac_monty.sources.gidd import GIDDDataSource, GIDDTransformer

    data_source = GIDDDataSource(data=file_generic_data_source(input_path, source_url=GIDD_SOURCE_URL))
    return collect_transformer_items(GIDDTransformer(data_source, default_batch_geocoder()))


def convert_gidd(input_path: Path, output_dir: Path) -> None:
    """Export IDMC GIDD data. *input_path*: GIDD disaggregation GeoJSON file (a ``FeatureCollection``).

    An event that the transformer cannot map (for example ``Mixed disasters``, which
    has no hazard code) is skipped with a warning; the other events are exported.
    """
    export_transformer_items(
        items=iter_gidd_stac_items(input_path),
        source_slug="idmc-gidd",
        provider=_IDMC_PROVIDER,
        output_dir=output_dir,
    )


def iter_idu_stac_items(input_path: Path) -> list[Item]:
    from pystac_monty.sources.idu import IDUDataSource, IDUTransformer

    data_source = IDUDataSource(data=file_generic_data_source(input_path, source_url=IDU_SOURCE_URL))
    return collect_transformer_items(IDUTransformer(data_source, default_batch_geocoder()))


def convert_idu(input_path: Path, output_dir: Path) -> None:
    """Export IDMC IDU data. *input_path*: JSON array of IDU records (the ``idus/all`` API response).

    An event that the transformer cannot map (for example ``Mixed disasters``, which
    has no hazard code) is skipped with a warning; the other events are exported.
    """
    export_transformer_items(
        items=iter_idu_stac_items(input_path),
        source_slug="idmc-idu",
        provider=_IDMC_PROVIDER,
        output_dir=output_dir,
    )


# The public EM-DAT site. EM-DAT data needs a registered account, so the input is
# always a local export; a file URI would make the output depend on its place.
EMDAT_SOURCE_URL = "https://public.emdat.be/"
_EMDAT_EXCEL_SUFFIXES = {".xlsx", ".xls"}


def emdat_data_source_input(input_path: Path) -> File | Memory:
    """Give the transformer input for an EM-DAT export file.

    A spreadsheet (the custom request export of the EM-DAT site) is read in memory,
    as the transformer does for Excel content. All other files are read as the JSON
    response of the EM-DAT GraphQL API (``data.public_emdat.data``).
    """
    path = input_path.resolve()
    if path.suffix.lower() in _EMDAT_EXCEL_SUFFIXES:
        return Memory(content=str(path), data_type=DataType.MEMORY)
    return File(path=str(path), data_type=DataType.FILE)


def iter_emdat_stac_items(input_path: Path) -> list[Item]:
    from pystac_monty.sources.emdat import EMDATDataSource, EMDATTransformer

    data_source = EMDATDataSource(
        data=GenericDataSource(source_url=EMDAT_SOURCE_URL, input_data=emdat_data_source_input(input_path))
    )
    return collect_transformer_items(EMDATTransformer(data_source, default_batch_geocoder()))


def convert_emdat(input_path: Path, output_dir: Path) -> None:
    """Export EM-DAT data.

    *input_path*: an EM-DAT custom request spreadsheet (``.xlsx``), or the JSON
    response of the EM-DAT GraphQL API.
    """
    export_transformer_items(
        items=iter_emdat_stac_items(input_path),
        source_slug="emdat",
        provider=Provider(name="EM-DAT", roles=[ProviderRole.PRODUCER], url="https://www.emdat.be/"),
        output_dir=output_dir,
    )


def iter_gdacs_stac_items(input_path: Path) -> list[Item]:
    from pystac_monty.sources.gdacs import GDACSTransformer

    data_source = load_gdacs_data_source_from_bundle(input_path)
    return collect_transformer_items(GDACSTransformer(data_source, default_batch_geocoder()))


def convert_gdacs(input_path: Path, output_dir: Path) -> None:
    """Export GDACS data. *input_path*: ``GdacsDataSourceType`` bundle JSON with relative file paths."""
    export_transformer_items(
        items=iter_gdacs_stac_items(input_path),
        source_slug="gdacs",
        provider=Provider(name="GDACS", roles=[ProviderRole.PRODUCER], url="https://www.gdacs.org/"),
        output_dir=output_dir,
    )


def load_pdc_data_source_from_bundle(bundle_path: Path) -> Any:
    """Load a :class:`~pystac_monty.sources.pdc.PDCDataSource` from a bundle JSON file.

    One PDC hazard needs several files: the hazard list, zero or more exposure detail
    snapshots, and the hazard geometry. *bundle_path* is a serialized
    :class:`~pystac_monty.sources.common.PDCDataSourceType`::

        {
          "source_url": "https://...",
          "uuid": "<hazard uuid>",
          "hazard_data": {"path": "hazard_data.json"},
          "exposure_detail_data": [{"path": "exposure_detail.json"}],
          "geojson_path": "https://.../get_mags?hazard_id=<hazard id>"
        }

    Relative paths are resolved against the bundle directory. ``exposure_detail_data``
    is optional. ``geojson_path`` is the href of the ``Maps`` asset: a URL is kept as
    it is, so that the output does not depend on the place of the bundle. Bundle assembly
    belongs in ``montandon-etl``; this loader only wires files into the transformer.
    """
    from pystac_monty.sources.pdc import PDCDataSource

    base_dir = bundle_path.parent
    raw = json.loads(bundle_path.read_text(encoding="utf-8"))

    # The transformer does not read this file: it writes the value as the href of the `Maps` asset.
    geojson_path: str = raw["geojson_path"]

    def file_input(entry: dict[str, Any]) -> File:
        return File(path=_resolve_file_path(entry["path"], base_dir), data_type=DataType.FILE)

    return PDCDataSource(
        data=PDCDataSourceType(
            source_url=raw["source_url"],
            uuid=raw["uuid"],
            hazard_data=file_input(raw["hazard_data"]),
            exposure_detail_data=[file_input(entry) for entry in raw.get("exposure_detail_data", [])],
            geojson_path=geojson_path if "://" in geojson_path else _resolve_file_path(geojson_path, base_dir),
        )
    )


def iter_pdc_stac_items(input_path: Path) -> list[Item]:
    from pystac_monty.sources.pdc import PDCTransformer

    data_source = load_pdc_data_source_from_bundle(input_path)
    return collect_transformer_items(PDCTransformer(data_source, default_batch_geocoder()))


def convert_pdc(input_path: Path, output_dir: Path) -> None:
    """Export PDC data. *input_path*: ``PDCDataSourceType`` bundle JSON with relative file paths."""
    export_transformer_items(
        items=iter_pdc_stac_items(input_path),
        source_slug="pdc",
        provider=Provider(name="Pacific Disaster Center (PDC)", roles=[ProviderRole.PRODUCER], url="https://www.pdc.org/"),
        output_dir=output_dir,
    )


def convert_charter(input_path: Path, output_dir: Path) -> None:
    """Export Charter data. *input_path*: directory of activation, area, and response sidecar JSON files."""
    from pystac_monty.sources.charter import convert_charter_activations

    convert_charter_activations(input_path, output_dir)


def convert_cems(input_path: Path, output_dir: Path) -> None:
    """Export CEMS data. *input_path*: CEMS detail JSON file or directory of ``*-detail.json`` fixtures."""
    from pystac_monty.sources.cems import convert_cems as _convert_cems

    _convert_cems(input_path, output_dir)


BatchExportFn = Callable[[Path, Path], None]

BATCH_EXPORTS: dict[str, BatchExportFn] = {
    "glide": convert_glide,
    "gfd": convert_gfd,
    "gdacs": convert_gdacs,
    "charter": convert_charter,
    "cems": convert_cems,
    "emdat": convert_emdat,
    "idmc-gidd": convert_gidd,
    "idmc-idu": convert_idu,
    "pdc": convert_pdc,
}


def run_batch(name: str, input_path: Path, output_dir: Path) -> None:
    BATCH_EXPORTS[name](input_path, output_dir)
