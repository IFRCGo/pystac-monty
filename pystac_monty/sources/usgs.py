"""USGS data transformer for STAC Items."""

import json
import logging
import os
import typing
from dataclasses import dataclass
from datetime import datetime
from enum import Enum

import pytz
from pydantic import BaseModel
from pystac import Asset, Item, Link
from shapely.geometry import Point, mapping, shape

from pystac_monty.extension import (
    HazardDetail,
    ImpactDetail,
    MontyEstimateType,
    MontyExtension,
    MontyImpactExposureCategory,
    MontyImpactType,
)
from pystac_monty.hazard_profiles import MontyHazardProfiles
from pystac_monty.sources.common import GenericDataSource, MontyDataTransformer, USGSDataSourceType
from pystac_monty.sources.gdacs import DataType, MontyDataSourceV3
from pystac_monty.sources.utils import unique_in_order
from pystac_monty.validators.usgs import ContentDetail, EmpiricalValidator, USGSValidator

logger = logging.getLogger(__name__)

STAC_EVENT_ID_PREFIX = "usgs-event-"
STAC_HAZARD_ID_PREFIX = "usgs-hazard-"
STAC_IMPACT_ID_PREFIX = "usgs-impact-"


class USGSSourceType(Enum):
    EVENT = "geteventdata"
    LOSS = "getlossdata"


class USGSEvent(BaseModel):
    type: str
    data: GenericDataSource


class USGSLossData(BaseModel):
    type: str
    data: GenericDataSource


@dataclass
class USGSDataSource(MontyDataSourceV3):
    type: USGSSourceType
    source_url: str
    event_data = typing.Union[str, dict]
    event_data_file_path: str
    event: USGSEvent
    loss_data_file_path: str
    loss_data: USGSLossData

    def __init__(self, data: USGSDataSourceType, eoapi_url: str | None = None):
        super().__init__(root=data, eoapi_url=eoapi_url)
        self.source_url = data.source_url

        def handle_file_data():
            if os.path.isfile(data.event_data.path):
                self.event_data_file_path = data.event_data.path
            else:
                raise ValueError("File path does not exist")

            if data.loss_data and os.path.isfile(data.loss_data.path):
                self.loss_data_file_path = data.loss_data.path

        def handle_memory_data(): ...

        input_data_type = data.event_data.data_type
        match input_data_type:
            case DataType.FILE:
                handle_file_data()
            case DataType.MEMORY:
                handle_memory_data()
            case _:
                typing.assert_never(input_data_type)

    def get_event_data(self) -> typing.Union[dict, str]:
        if self.root.event_data.data_type == DataType.FILE:
            with open(self.event_data_file_path, "r", encoding="utf-8") as f:
                self.event_data = json.loads(f.read())
        return self.event_data

    def get_loss_data(self) -> typing.Union[dict, str, None]:
        if self.root.loss_data is None:
            return []
        if self.root.loss_data and self.root.loss_data.data_type == DataType.FILE:
            with open(self.loss_data_file_path, "r", encoding="utf-8") as f:
                self.loss_data = json.loads(f.read())
                return self.loss_data
        return self.loss_data

    def get_input_data_type(self) -> DataType:
        return self.root.event_data.data_type

    def get_source_url(self) -> str:
        return self.source_url


class USGSTransformer(MontyDataTransformer[USGSDataSource]):
    """Transforms USGS earthquake event data into STAC Items."""

    hazard_profiles = MontyHazardProfiles()
    source_name = "usgs"
    source_doc = "docs/model/sources/USGS/README.md"

    # Asset key -> (file in products.shakemap.contents, media type, title, roles).
    # The keys and the files are the ones in the "ShakeMap Assets" table of the source doc.
    _SHAKEMAP_ASSETS: dict[str, tuple[str, str, str, list[str]]] = {
        "intensity_map": ("download/intensity.jpg", "image/jpeg", "Intensity Map", ["overview"]),
        "intensity_overlay": ("download/intensity_overlay.png", "image/png", "Intensity Overlay", ["overview"]),
        "pga_map": ("download/pga.jpg", "image/jpeg", "Peak Ground Acceleration Map", ["overview"]),
        "pgv_map": ("download/pgv.jpg", "image/jpeg", "Peak Ground Velocity Map", ["overview"]),
        "mmi_contours": ("download/cont_mi.json", "application/geo+json", "MMI Contours", ["data"]),
        "grid": ("download/grid.xml", "application/xml", "Ground Motion Grid", ["data"]),
        "uncertainty": ("download/uncertainty.xml", "application/xml", "Uncertainty Grid", ["data"]),
        "stations": ("download/stationlist.json", "application/json", "Station List", ["data"]),
        "rupture": ("download/rupture.json", "application/json", "Fault Rupture", ["data"]),
    }

    @classmethod
    def _add_shakemap_assets(cls, hazard_item: Item, contents: dict[str, ContentDetail]) -> None:
        """Attach the documented ShakeMap assets whose files exist in the shakemap product."""
        for key, (file, media_type, title, roles) in cls._SHAKEMAP_ASSETS.items():
            content = contents.get(file)
            if content is None and key == "intensity_map":
                # Some ShakeMap products have only the thumbnail of the intensity map.
                content, media_type = contents.get("download/pin-thumbnail.png"), "image/png"
            if content is None:
                continue
            hazard_item.add_asset(key, Asset(href=content.url, media_type=media_type, title=title, roles=list(roles)))

    @staticmethod
    def iso2_to_iso3(iso2: str) -> str:
        """Convert ISO 2-letter country code to ISO 3-letter country code.

        Args:
            iso2: ISO 2-letter country code

        Returns:
            ISO 3-letter country code
        """
        # Common ISO2 to ISO3 mappings
        iso_mappings = {
            "AF": "AFG",
            "AL": "ALB",
            "DZ": "DZA",
            "AS": "ASM",
            "AD": "AND",
            "AO": "AGO",
            "AI": "AIA",
            "AQ": "ATA",
            "AG": "ATG",
            "AR": "ARG",
            "AM": "ARM",
            "AW": "ABW",
            "AU": "AUS",
            "AT": "AUT",
            "AZ": "AZE",
            "BS": "BHS",
            "BH": "BHR",
            "BD": "BGD",
            "BB": "BRB",
            "BY": "BLR",
            "BE": "BEL",
            "BZ": "BLZ",
            "BJ": "BEN",
            "BM": "BMU",
            "BT": "BTN",
            "BO": "BOL",
            "BA": "BIH",
            "BW": "BWA",
            "BV": "BVT",
            "BR": "BRA",
            "IO": "IOT",
            "BN": "BRN",
            "BG": "BGR",
            "BF": "BFA",
            "BI": "BDI",
            "KH": "KHM",
            "CM": "CMR",
            "CA": "CAN",
            "CV": "CPV",
            "KY": "CYM",
            "CF": "CAF",
            "TD": "TCD",
            "CL": "CHL",
            "CN": "CHN",
            "CX": "CXR",
            "CC": "CCK",
            "CO": "COL",
            "KM": "COM",
            "CG": "COG",
            "CD": "COD",
            "CK": "COK",
            "CR": "CRI",
            "CI": "CIV",
            "HR": "HRV",
            "CU": "CUB",
            "CY": "CYP",
            "CZ": "CZE",
            "DK": "DNK",
            "DJ": "DJI",
            "DM": "DMA",
            "DO": "DOM",
            "EC": "ECU",
            "EG": "EGY",
            "SV": "SLV",
            "GQ": "GNQ",
            "ER": "ERI",
            "EE": "EST",
            "ET": "ETH",
            "FK": "FLK",
            "FO": "FRO",
            "FJ": "FJI",
            "FI": "FIN",
            "FR": "FRA",
            "GF": "GUF",
            "PF": "PYF",
            "TF": "ATF",
            "GA": "GAB",
            "GM": "GMB",
            "GE": "GEO",
            "DE": "DEU",
            "GH": "GHA",
            "GI": "GIB",
            "GR": "GRC",
            "GL": "GRL",
            "GD": "GRD",
            "GP": "GLP",
            "GU": "GUM",
            "GT": "GTM",
            "GN": "GIN",
            "GW": "GNB",
            "GY": "GUY",
            "HT": "HTI",
            "HM": "HMD",
            "VA": "VAT",
            "HN": "HND",
            "HK": "HKG",
            "HU": "HUN",
            "IS": "ISL",
            "IN": "IND",
            "ID": "IDN",
            "IR": "IRN",
            "IQ": "IRQ",
            "IE": "IRL",
            "IL": "ISR",
            "IT": "ITA",
            "JM": "JAM",
            "JP": "JPN",
            "JO": "JOR",
            "KZ": "KAZ",
            "KE": "KEN",
            "KI": "KIR",
            "KP": "PRK",
            "KR": "KOR",
            "KW": "KWT",
            "KG": "KGZ",
            "LA": "LAO",
            "LV": "LVA",
            "LB": "LBN",
            "LS": "LSO",
            "LR": "LBR",
            "LY": "LBY",
            "LI": "LIE",
            "LT": "LTU",
            "LU": "LUX",
            "MO": "MAC",
            "MK": "MKD",
            "MG": "MDG",
            "MW": "MWI",
            "MY": "MYS",
            "MV": "MDV",
            "ML": "MLI",
            "MT": "MLT",
            "MH": "MHL",
            "MQ": "MTQ",
            "MR": "MRT",
            "MU": "MUS",
            "YT": "MYT",
            "MX": "MEX",
            "FM": "FSM",
            "MD": "MDA",
            "MC": "MCO",
            "MN": "MNG",
            "MS": "MSR",
            "MA": "MAR",
            "MZ": "MOZ",
            "MM": "MMR",
            "NA": "NAM",
            "NR": "NRU",
            "NP": "NPL",
            "NL": "NLD",
            "NC": "NCL",
            "NZ": "NZL",
            "NI": "NIC",
            "NE": "NER",
            "NG": "NGA",
            "NU": "NIU",
            "NF": "NFK",
            "MP": "MNP",
            "NO": "NOR",
            "OM": "OMN",
            "PK": "PAK",
            "PW": "PLW",
            "PS": "PSE",
            "PA": "PAN",
            "PG": "PNG",
            "PY": "PRY",
            "PE": "PER",
            "PH": "PHL",
            "PN": "PCN",
            "PL": "POL",
            "PT": "PRT",
            "PR": "PRI",
            "QA": "QAT",
            "RE": "REU",
            "RO": "ROU",
            "RU": "RUS",
            "RW": "RWA",
            "SH": "SHN",
            "KN": "KNA",
            "LC": "LCA",
            "PM": "SPM",
            "VC": "VCT",
            "WS": "WSM",
            "SM": "SMR",
            "ST": "STP",
            "SA": "SAU",
            "SN": "SEN",
            "SC": "SYC",
            "SL": "SLE",
            "SG": "SGP",
            "SK": "SVK",
            "SI": "SVN",
            "SB": "SLB",
            "SO": "SOM",
            "ZA": "ZAF",
            "GS": "SGS",
            "ES": "ESP",
            "LK": "LKA",
            "SD": "SDN",
            "SR": "SUR",
            "SJ": "SJM",
            "SZ": "SWZ",
            "SE": "SWE",
            "CH": "CHE",
            "SY": "SYR",
            "TW": "TWN",
            "TJ": "TJK",
            "TZ": "TZA",
            "TH": "THA",
            "TL": "TLS",
            "TG": "TGO",
            "TK": "TKL",
            "TO": "TON",
            "TT": "TTO",
            "TN": "TUN",
            "TR": "TUR",
            "TM": "TKM",
            "TC": "TCA",
            "TV": "TUV",
            "UG": "UGA",
            "UA": "UKR",
            "AE": "ARE",
            "GB": "GBR",
            "US": "USA",
            "UM": "UMI",
            "UY": "URY",
            "UZ": "UZB",
            "VU": "VUT",
            "VE": "VEN",
            "VN": "VNM",
            "VG": "VGB",
            "VI": "VIR",
            "WF": "WLF",
            "EH": "ESH",
            "YE": "YEM",
            "ZM": "ZMB",
            "ZW": "ZWE",
        }
        # Fallback: iso2 is returned in case mapping not found.
        return iso_mappings.get(iso2.upper(), iso2)

    def _get_primary_country_from_losses(self, losspager_items: typing.List[EmpiricalValidator] | None) -> typing.Optional[str]:
        """Derive the most-affected country's ISO3 code from PAGER fatality estimates.

        Used as a fallback when point-based reverse geocoding of the epicenter fails,
        e.g. because the epicenter falls just offshore of the affected country.
        """
        if not losspager_items:
            return None

        fatalities_by_country: dict[str, int] = {}
        for loss_data in losspager_items:
            if not loss_data.empirical_fatality:
                continue
            for country in loss_data.empirical_fatality.country_fatalities:
                fatalities_by_country[country.country_code] = (
                    fatalities_by_country.get(country.country_code, 0) + country.fatalities
                )

        if not fatalities_by_country or max(fatalities_by_country.values()) == 0:
            return None
        # Use the max affected country
        primary_iso2 = max(fatalities_by_country, key=fatalities_by_country.get)
        return self.iso2_to_iso3(primary_iso2)

    def get_stac_items(self) -> typing.Generator[Item, None, None]:
        """Creates the STAC Items"""
        self.transform_summary.mark_as_started()

        item_data = self.data_source.get_event_data()
        losspager_data = self.data_source.get_loss_data()

        # Note that only one datapoint is sent
        self.transform_summary.increment_rows(1)
        try:

            def get_validated_data(items: list[dict[str, typing.Any]]) -> typing.List[EmpiricalValidator]:
                validated_losspager_data: list[EmpiricalValidator] = []
                for item in items:
                    obj = EmpiricalValidator(**item)
                    validated_losspager_data.append(obj)
                return validated_losspager_data

            validated_item = USGSValidator(**item_data)
            losspager_validated_items = get_validated_data(losspager_data)

            if event_item := self.make_source_event_item(item_data=validated_item, losspager_items=losspager_validated_items):
                hazard_item = self.make_hazard_event_item(event_item=event_item, data_item=validated_item)
                impact_items = self.make_impact_items(
                    event_item=event_item,
                    hazard_item=hazard_item,
                    losspager_items=losspager_validated_items,
                    pager_urls=self._get_pager_urls(validated_item),
                )

                all_items = [event_item, hazard_item] + impact_items
                self.set_item_hrefs(items=all_items, eoapi_url=self.data_source.eoapi_url)
                self.add_related_links(event_item=event_item, hazard_items=[hazard_item], impact_items=impact_items)

                yield event_item
                yield hazard_item
                yield from impact_items
            else:
                self.transform_summary.increment_failed_rows(1)
        except Exception:
            self.transform_summary.increment_failed_rows(1)
            logger.warning("Failed to process the USGS data.", exc_info=True)

        self.transform_summary.mark_as_complete()

    # TODO This method is deprecated
    def make_items(self) -> typing.List[Item]:
        return list(self.get_stac_items())

    def make_source_event_item(
        self, item_data: USGSValidator, losspager_items: typing.List[EmpiricalValidator] | None = None
    ) -> Item:
        """Create source event item from USGS data."""

        # Create geometry from coordinates
        longitude = item_data.geometry.coordinates[0]
        latitude = item_data.geometry.coordinates[1]
        point = Point(longitude, latitude)

        event_datetime = datetime.fromtimestamp(item_data.properties.time / 1_000, pytz.UTC)

        # Depth (km): the ShakeMap depth, else the hypocentre depth (third coordinate of the event)
        # NOTE: Always a float or absent, never a placeholder string (GeoParquet needs one type per column)
        eq_depth: float | None = None
        if item_data.properties.products.shakemap:
            eq_depth = float(item_data.properties.products.shakemap[0].properties.depth)
        elif len(item_data.geometry.coordinates) > 2 and item_data.geometry.coordinates[2] is not None:
            eq_depth = float(item_data.geometry.coordinates[2])

        item = Item(
            id=f"{STAC_EVENT_ID_PREFIX}{item_data.id}",
            geometry=mapping(point),
            bbox=[longitude, latitude, longitude, latitude],
            datetime=event_datetime,
            properties={
                "title": item_data.properties.title,
                "description": item_data.properties.place,
                "eq:magnitude": item_data.properties.mag,
                "eq:magnitude_type": item_data.properties.magType,
                "eq:status": item_data.properties.status,
                "eq:tsunami": bool(item_data.properties.tsunami),
                "eq:felt": item_data.properties.felt,
            },
        )
        if eq_depth is not None:
            item.properties["eq:depth"] = eq_depth

        # Add Monty extension
        MontyExtension.add_to(item)
        monty = MontyExtension.ext(item)
        monty.src_event_id = str(item_data.id)
        monty.episode_number = 1
        monty.hazard_codes = ["GH0101", "nat-geo-ear-gro", "EQ"]

        iso3 = self.geocoder.get_iso3_from_point(point) or self._get_primary_country_from_losses(losspager_items)
        if not iso3:
            logger.warning(
                "Could not resolve a country code for USGS event %s at (lon=%s, lat=%s); falling back to 'UNK'",
                item_data.id,
                longitude,
                latitude,
            )
            iso3 = "UNK"
        country_codes = [iso3]

        monty.country_codes = country_codes

        hazard_keywords = self.hazard_profiles.get_keywords(monty.hazard_codes)
        item.properties["keywords"] = unique_in_order(hazard_keywords + country_codes)

        # Compute correlation ID
        monty.compute_and_set_correlation_id(hazard_profiles=self.hazard_profiles)

        # Set collection and roles
        item.set_collection(self.get_event_collection())
        item.properties["roles"] = ["source", "event"]

        # Add source link and assets
        item.add_link(Link("via", self.data_source.get_source_url(), "application/json", "USGS Event Data"))
        item.add_asset(
            "source",
            Asset(
                href=self.data_source.get_source_url(),
                media_type="application/geo+json",
                title="USGS GeoJSON Source",
                roles=["source"],
            ),
        )

        return item

    def make_hazard_event_item(self, event_item: Item, data_item: USGSValidator) -> Item:
        """Create hazard item (ShakeMap) from USGS data."""

        hazard_item = event_item.clone()
        hazard_item.id = f"{STAC_HAZARD_ID_PREFIX}{hazard_item.id.replace(STAC_EVENT_ID_PREFIX, '')}-shakemap"

        # extent the hazard zone with the shakemap extent
        shakemap = None
        shakemaps = data_item.properties.products.shakemap or []
        if shakemaps:
            shakemap = shakemaps[0]

        if shakemap:
            extent = [
                float(shakemap.properties.minimum_longitude or 0.0),
                float(shakemap.properties.minimum_latitude or 0.0),
                float(shakemap.properties.maximum_longitude or 0.0),
                float(shakemap.properties.maximum_latitude or 0.0),
            ]
        else:
            extent = [0.0, 0.0, 0.0, 0.0]

        hazard_item.bbox = extent
        # polygon from extent
        hazard_item.geometry = mapping(
            shape(
                {
                    "type": "Polygon",
                    "coordinates": [
                        [
                            [extent[0], extent[1]],
                            [extent[2], extent[1]],
                            [extent[2], extent[3]],
                            [extent[0], extent[3]],
                            [extent[0], extent[1]],
                        ]
                    ],
                }
            )
        )

        # Set collection and roles
        hazard_item.set_collection(self.get_hazard_collection())
        hazard_item.properties["roles"] = ["source", "hazard"]

        # Add hazard detail
        monty = MontyExtension.ext(hazard_item)
        monty.hazard_detail = HazardDetail(
            severity_value=float(event_item.properties.get("eq:magnitude", 0)),
            severity_unit=event_item.properties.get("eq:magnitude_type", ""),
            estimate_type=MontyEstimateType.PRIMARY,
        )

        if shakemap:
            self._add_shakemap_assets(hazard_item, shakemap.contents)

        return hazard_item

    @staticmethod
    def _get_pager_urls(data_item: USGSValidator) -> dict[str, str]:
        """Map PAGER product file names (e.g. 'onepager.pdf') to their URLs."""
        losspagers = data_item.properties.products.losspager or []
        if not losspagers:
            return {}
        return {name: content.url for name, content in losspagers[0].contents.items()}

    def make_impact_items(
        self,
        event_item: Item,
        hazard_item: Item,
        losspager_items: typing.List[EmpiricalValidator],
        pager_urls: dict[str, str],
    ) -> typing.List[Item]:
        """Create impact items (PAGER) from USGS data."""
        if not losspager_items:
            return []

        impact_items = []

        # Create fatalities impact item
        for loss_data in losspager_items:
            if loss_data.empirical_fatality:
                for country in loss_data.empirical_fatality.country_fatalities:
                    if not country.fatalities:
                        continue
                    fatalities_item = self._create_impact_item_from_losses(
                        "fatalities",
                        MontyImpactExposureCategory.ALL_PEOPLE,
                        MontyImpactType.DEATH,
                        country.fatalities,
                        "people",
                        country.country_code,
                        hazard_item,
                        event_item,
                        pager_urls,
                    )
                    impact_items.append(fatalities_item)

            # Create economic losses impact item
            if loss_data.empirical_economic:
                for country in loss_data.empirical_economic.country_dollars:
                    if not country.us_dollars:
                        continue
                    economic_item = self._create_impact_item_from_losses(
                        "economic",
                        MontyImpactExposureCategory.BUILDINGS,
                        MontyImpactType.LOSS_COST,
                        country.us_dollars,
                        "usd",
                        country.country_code,
                        hazard_item,
                        event_item,
                        pager_urls,
                    )
                    impact_items.append(economic_item)

        return impact_items

    def _create_impact_item_from_losses(
        self,
        impact_type: str,
        category: MontyImpactExposureCategory,
        imp_type: MontyImpactType,
        value: float,
        unit: str,
        iso2: str,
        hazard_item: Item,
        event_item: Item,
        pager_urls: dict[str, str],
    ) -> Item:
        """Helper method to create impact items from PAGER losses data."""

        impact_item = event_item.clone()
        impact_item.id = (
            f"{impact_item.id.replace(STAC_EVENT_ID_PREFIX, STAC_IMPACT_ID_PREFIX)}-{impact_type}-{self.iso2_to_iso3(iso2)}"
        )

        # Set title and description
        title_prefix = "Estimated Fatalities" if impact_type == "fatalities" else "Estimated Economic Losses"
        impact_item.properties["title"] = f"{title_prefix} for {event_item.properties['title']}"
        impact_item.properties["description"] = f"PAGER {title_prefix.lower()} for {event_item.common_metadata.title}"

        # Set collection and roles
        impact_item.set_collection(self.get_impact_collection())
        impact_item.properties["roles"] = ["source", "impact"]

        impact_item.properties["forecasted"] = False

        # Add impact detail
        monty = MontyExtension.ext(impact_item)
        monty.country_codes = [self.iso2_to_iso3(iso2)]
        monty.impact_detail = ImpactDetail(
            category=category,
            type=imp_type,
            value=value,
            unit=unit,
            estimate_type=MontyEstimateType.MODELLED,
        )
        geom = self.geocoder.get_geometry_from_iso3(monty.country_codes[0], simplified=True)
        if geom:
            # intersect with the hazard geometry
            geom = shape(geom["geometry"]).intersection(shape(hazard_item.geometry))
        impact_item.geometry = mapping(geom)
        impact_item.bbox = geom.bounds

        alert_file = "alertfatal.pdf" if impact_type == "fatalities" else "alertecon.pdf"
        self._add_pager_assets(impact_item, pager_urls, alert_file, impact_type)

        return impact_item

    @staticmethod
    def _add_pager_assets(impact_item: Item, pager_urls: dict[str, str], alert_file: str, impact_type: str) -> None:
        """Attach PAGER report assets whose files exist in the losspager product."""
        pager_assets: dict[str, typing.Any] = {
            "pager_onepager": {
                "file": "onepager.pdf",
                "media_type": "application/pdf",
                "title": "PAGER One-Pager Report",
                "roles": ["data"],
            },
            "pager_exposure": {
                "file": "json/exposures.json",
                "media_type": "application/json",
                "title": "PAGER Exposure Data",
                "roles": ["data"],
            },
            "pager_alert": {
                "file": alert_file,
                "media_type": "application/pdf",
                "title": f"PAGER {impact_type.title()} Alert",
                "roles": ["data"],
            },
        }

        for key, asset_info in pager_assets.items():
            href = pager_urls.get(asset_info.pop("file"))
            if not href:
                continue
            impact_item.add_asset(key, Asset(href=href, **asset_info))
