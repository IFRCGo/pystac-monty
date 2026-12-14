import logging
import math
import mimetypes
import os
import re
import typing
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Union

import ijson
from pystac import Asset, Item, Link
from shapely.geometry import Point, mapping

from pystac_monty.extension import HazardDetail, MontyEstimateType, MontyExtension
from pystac_monty.hazard_profiles import MontyHazardProfiles
from pystac_monty.sources.common import (
    DataType,
    File,
    GenericDataSource,
    Memory,
    MontyDataSourceV3,
    MontyDataTransformer,
)
from pystac_monty.sources.utils import unique_in_order
from pystac_monty.validators.glide import GlideSetValidator

logger = logging.getLogger(__name__)

STAC_EVENT_ID_PREFIX = "glide-event-"
STAC_HAZARD_ID_PREFIX = "glide-hazard-"

# A GLIDE number with its country part, e.g. "TC-2026-000199-IND".
# The country part is "---" when GLIDE has no country for the record.
GLIDE_NUMBER_PATTERN = re.compile(r"^[A-Z]{2}-\d{4}-\d{6}-([A-Z]{3}|---)$")


def parse_glide_magnitude(raw: str | float | None) -> float | None:
    """GLIDE magnitude (a free-text string such as "7.1", "0" or " ") to a float; None when blank or not a number"""
    if raw is None or isinstance(raw, bool):
        return None
    if isinstance(raw, (int, float)):
        value = float(raw)
    else:
        text = str(raw).strip()
        if not text:
            return None
        try:
            value = float(text)
        except ValueError:
            return None
    return value if math.isfinite(value) else None


def glide_number(event: str, number: str, geocode: str) -> str:
    """Return the GLIDE number of a GLIDE record, e.g. `TC-2026-000199-IND`."""
    return f"{event}-{number}-{geocode}"


def glide_event_item_id(glide: str) -> str:
    """Return the id of the GLIDE event item for a GLIDE number.

    This is the only place that builds the id. Other transformers that link to a
    GLIDE event (for example GDACS) must use it, so that the link reaches the item.
    """
    return f"{STAC_EVENT_ID_PREFIX}{glide}"


AC_TAG_PATTERN = re.compile(r"\(([A-Za-z]+)(?::\s*([A-Za-z][A-Za-z \-]*))?\)\s*$")

AC_TAG_HAZARD_CODES: dict[str, list[str]] = {
    "road": ["TL0405", "tec-tra-roa-roa", "AC"],
    "rail": ["TL0404", "tec-tra-rai-rai", "AC"],
    "water": ["TL0402", "tec-tra-wat-wat", "AC"],
    "air": ["TL0401", "tec-tra-air-air", "AC"],
    "misc:fire": ["TL0305", "tec-mis-fir-fir", "FR"],
    "ind:fire": ["TL0305", "tec-ind-fir-fir", "FR"],
    "misc:explosion": ["TL0304", "tec-ind-exp-exp", "AC"],
    "ind:explosion": ["TL0304", "tec-ind-exp-exp", "AC"],
    "misc:collapse": ["TL0201", "tec-mis-col-col", "AC"],
    "ind:collapse": ["TL0201", "tec-mis-col-col", "AC"],
    "ind:gas leak": ["TL0301", "tec-ind-gas-gas", "AC"],
    "ind:chemical spill": ["TL0301", "tec-ind-che-che", "AC"],
    "ind:other": ["TL0207", "tec-ind-ind-ind", "AC"],
    # "misc:other" deliberately absent -- covers stampedes, poisonings,
}

AC_FREETEXT_HAZARD_CODES: list[tuple[re.Pattern, list[str]]] = [
    (
        re.compile(r"\b(plane|aircraft|airplane|jet|helicopter|airline|flight|air)\b.*\b(crash|accident|down)\b", re.IGNORECASE),
        ["TL0401", "tec-tra-air-air", "AC"],
    ),
    (
        re.compile(r"\b(ship|boat|vessel|ferry|dhow|barge)\w*\b|\bshipwreck\b|\bcapsiz\w+\b|\bdrown\w*\b", re.IGNORECASE),
        ["TL0402", "tec-tra-wat-wat", "AC"],
    ),
    (
        re.compile(r"\btrain\b|\brail\w*\b|\blocomotive\b|\bderail\w*\b", re.IGNORECASE),
        ["TL0404", "tec-tra-rai-rai", "AC"],
    ),
    (
        re.compile(
            r"\b(bus|minibus|car|truck|lorry|van|vehicle|motorcycle|taxi)\w*\b.{0,30}\b(accident|crash|collision)\b"
            r"|\b(accident|crash|collision)\b.{0,30}\b(bus|minibus|car|truck|lorry|van|vehicle|motorcycle|taxi)\w*\b"
            r"|\broad\s*(traffic\s*)?accident\b",
            re.IGNORECASE,
        ),
        ["TL0405", "tec-tra-roa-roa", "AC"],
    ),
    (
        re.compile(
            r"\bcollapse\w*\b|\bbridge\s*failure\b|\bdam\s*(break|failure|burst)\b|\btunnel\s*(collapse|failure)\b", re.IGNORECASE
        ),
        ["TL0201", "tec-mis-col-col", "AC"],
    ),
    (
        re.compile(r"\bexplo\w+\b|\bblast\b", re.IGNORECASE),
        ["TL0304", "tec-ind-exp-exp", "AC"],
    ),
    (
        re.compile(r"\bfire\b|\bblaze\b|\bburn\w*\b", re.IGNORECASE),
        ["TL0305", "tec-mis-fir-fir", "FR"],
    ),
]

# GLIDE tags "ET" (Extreme Temperature) comments with a trailing "(Cold wave)"
# or "(Heat wave)" suffix, same convention as the "AC" category tag above but
# without a ":subcategory" part.
ET_TAG_PATTERN = re.compile(r"\(([A-Za-z][A-Za-z \-]*)\)\s*$")

# tag key -> [UNDRR-ISC 2025, EM-DAT, GLIDE]. "ET" itself has no row in
# HazardProfiles.csv -- GLIDE conflates what UNDRR-ISC 2025 splits into
# Heatwave (HT) and Cold Wave (CW) -- so it must be refined from comments.
ET_TAG_HAZARD_CODES: dict[str, list[str]] = {
    "cold wave": ["MH0502", "nat-met-ext-col", "CW"],
    "heat wave": ["MH0501", "nat-met-ext-hea", "HT"],
}

# Fallback for "ET" comments with no structured "(Category)" suffix (e.g.
ET_FREETEXT_HAZARD_CODES: list[tuple[re.Pattern, list[str]]] = [
    (
        re.compile(r"\bheat\s*wave\b", re.IGNORECASE),
        ["MH0501", "nat-met-ext-hea", "HT"],
    ),
    (
        re.compile(r"\bcold\s*wave\b", re.IGNORECASE),
        ["MH0502", "nat-met-ext-col", "CW"],
    ),
]


@dataclass
class GlideDataSource(MontyDataSourceV3):
    file_path: str
    source_url: str
    data: str | dict
    data_source: File | Memory

    def __init__(self, data: GenericDataSource, eoapi_url: str | None = None):
        super().__init__(root=data, eoapi_url=eoapi_url)

        def handle_file_data():
            if os.path.isfile(self.input_data.path):
                self.file_path = self.input_data.path
            else:
                raise ValueError("File path does not exist")

        def handle_memory_data():
            if isinstance(self.input_data.content, dict):
                self.data = self.input_data.content
            else:
                raise ValueError("Data must be in JSON")

        input_data_type = self.input_data.data_type
        match input_data_type:
            case DataType.FILE:
                handle_file_data()
            case DataType.MEMORY:
                handle_memory_data()
            case _:
                typing.assert_never(input_data_type)

    def get_data(self) -> Union[dict, str]:
        if self.input_data.data_type == DataType.FILE:
            return self.file_path
        return self.data

    def get_input_data_type(self) -> DataType:
        return self.input_data.data_type


class GlideTransformer(MontyDataTransformer[GlideDataSource]):
    """
    Transforms Glide event data into STAC Items
    """

    hazard_profiles = MontyHazardProfiles()
    source_name = "glide"
    source_doc = "docs/model/sources/GLIDE/README.md"

    # FIXME: This is deprecated
    def make_items(self) -> list[Item]:
        return list(self.get_stac_items())

    def get_stac_items(self) -> typing.Generator[Item, None, None]:
        data_type = self.data_source.get_input_data_type()
        match data_type:
            case DataType.FILE:
                yield from self.get_stac_items_from_file()
            case DataType.MEMORY:
                yield from self.get_stac_items_from_memory()
            case _:
                typing.assert_never(data_type)

    def get_stac_items_from_file(self) -> typing.Generator[Item, None, None]:
        data_path = self.data_source.get_data()

        with open(data_path, "rb") as f:
            self.transform_summary.mark_as_started()

            glideset: list[dict] = ijson.items(f, "glideset.item")
            for row in glideset:
                self.transform_summary.increment_rows()
                try:

                    def parse_row_data(row: dict):
                        obj = GlideSetValidator(**row)
                        return obj

                    data = parse_row_data(row)
                    if event_item := self.make_source_event_items(data):
                        hazard_item = self.make_hazard_event_items(event_item)
                        all_items = [event_item, hazard_item]
                        self.set_item_hrefs(items=all_items, eoapi_url=self.data_source.eoapi_url)
                        self.add_related_links(event_item=event_item, hazard_items=[hazard_item])

                        yield event_item
                        yield hazard_item
                    else:
                        self.transform_summary.increment_failed_rows()
                except Exception:
                    self.transform_summary.increment_failed_rows()
                    logger.warning("Failed to process Glide data", exc_info=True)
            self.transform_summary.mark_as_complete()

    def get_stac_items_from_memory(self) -> typing.Generator[Item, None, None]:
        glideset: list[dict] = self.data_source.get_data()["glideset"]

        self.transform_summary.mark_as_started()
        for row in glideset:
            self.transform_summary.increment_rows()
            try:

                def parse_row_data(row: dict):
                    obj = GlideSetValidator(**row)
                    return obj

                data = parse_row_data(row)
                if event_item := self.make_source_event_items(data):
                    hazard_item = self.make_hazard_event_items(event_item)
                    all_items = [event_item, hazard_item]
                    self.set_item_hrefs(items=all_items, eoapi_url=self.data_source.eoapi_url)
                    self.add_related_links(event_item=event_item, hazard_items=[hazard_item])

                    yield event_item
                    yield hazard_item
                else:
                    self.transform_summary.increment_failed_rows()
            except Exception:
                self.transform_summary.increment_failed_rows()
                logger.warning("Failed to process Glide data", exc_info=True)
        self.transform_summary.mark_as_complete()

    def get_ac_hazard_codes(self, comments: str) -> list[str]:
        """
        Sub-classify GLIDE's generic "AC" (Accident) event using its comments field.
        The reason being there are more than one mapping in HazardProfiles.csv file.
        """
        text = comments or ""

        tag_match = AC_TAG_PATTERN.search(text)
        if tag_match:
            category, subcategory = tag_match.group(1), tag_match.group(2)
            if subcategory:
                normalized_subcategory = re.sub(r"\s+", " ", subcategory.strip()).lower()
                key = f"{category.lower()}:{normalized_subcategory}"
            else:
                key = category.lower()
            if key in AC_TAG_HAZARD_CODES:
                return AC_TAG_HAZARD_CODES[key]
            logger.warning(f"GLIDE 'AC' tag '{tag_match.group(0)}' not found in AC_TAG_HAZARD_CODES mapping.")

        for pattern, codes in AC_FREETEXT_HAZARD_CODES:
            if pattern.search(text):
                return codes

        logger.warning(f"GLIDE 'AC' comment '{text}' could not be classified into a hazard sub-type.")
        return []

    def get_et_hazard_codes(self, comments: str) -> list[str]:
        """
        Sub-classify GLIDE's generic "ET" (Extreme Temperature) event using its comments field.

        "ET" itself has no row in HazardProfiles.csv -- so use the
        info in comments to split into Heatwave (HT) and Cold Wave (CW).
        """
        text = comments or ""

        tag_match = ET_TAG_PATTERN.search(text)
        if tag_match:
            key = re.sub(r"\s+", " ", tag_match.group(1).strip()).lower()
            if key in ET_TAG_HAZARD_CODES:
                return ET_TAG_HAZARD_CODES[key]
            logger.warning(f"GLIDE 'ET' tag '{tag_match.group(0)}' not found in ET_TAG_HAZARD_CODES mapping.")

        for pattern, codes in ET_FREETEXT_HAZARD_CODES:
            if pattern.search(text):
                return codes

        logger.warning(f"GLIDE 'ET' comment '{text}' could not be classified into a hazard sub-type.")
        return []

    def get_hazard_codes(self, hazard: str, comments: str = "") -> list[str]:
        similar_hazard_mapping = {
            "SL": "LS",
            "WV": "SS",
        }
        hazard = similar_hazard_mapping.get(hazard, hazard)
        if hazard == "AC":
            return self.get_ac_hazard_codes(comments)
        if hazard == "ET":
            return self.get_et_hazard_codes(comments)
        hazard_mapping = {
            "EQ": ["GH0101", "nat-geo-ear-gro", "EQ"],
            "TC": ["MH0309", "nat-met-sto-tro", "TC"],
            "FL": ["MH0600", "nat-hyd-flo-flo", "FL"],
            "DR": ["MH0401", "nat-cli-dro-dro", "DR"],
            "WF": ["EN0205", "nat-cli-wil-wil", "WF"],
            "VO": ["GH0201", "nat-geo-vol-vol", "VO"],
            "TS": ["MH0705", "nat-geo-ear-tsu", "TS"],
            "CW": ["MH0502", "nat-met-ext-col", "CW"],
            "EP": ["BI0101", "nat-bio-epi-dis", "EP"],
            "EC": ["MH0307", "nat-met-sto-ext", "EC"],
            "FR": ["TL0305", "tec-ind-fir-fir", "FR"],
            "FF": ["MH0603", "nat-hyd-flo-fla", "FF"],
            "HT": ["MH0501", "nat-met-ext-hea", "HT"],
            "LS": ["GH0300", "nat-geo-mmd-lan", "LS"],  # NOTE: Equivalent to SL
            "MS": ["GH0303", "nat-hyd-mmw-mud", "MS"],
            "ST": ["MH0102", "nat-met-sto-sto", "ST"],
            "AV": ["MH0801", "nat-geo-mmd-ava", "AV"],
            "SS": ["MH0703", "nat-met-sto-sur", "SS"],  # NOTE: Equivalent to WV
            "TO": ["MH0305", "nat-met-sto-tor", "TO"],
            "VW": ["MH0301", "nat-met-sto-sto", "VW"],
        }
        if hazard not in hazard_mapping:
            logger.warning(f"GLIDE disaster type '{hazard}' not found in UNDRR-ISC 2025 mapping.")

        return hazard_mapping.get(hazard, [])

    def make_source_event_items(self, data: GlideSetValidator) -> Item | None:
        """Create source event items"""
        glide_id = glide_event_item_id(glide_number(data.event, data.number, data.geocode))
        latitude = data.latitude
        longitude = data.longitude
        event_date = {
            "year": data.year,
            "month": data.month,
            "day": data.day,
        }  # abs is used to ignore negative sign

        # GLIDE writes latitude 0.0 and longitude 0.0 when a record has no location.
        # `shape_type` is not a usable signal: it is 0 on most records that have
        # real coordinates.
        point = None if (latitude == 0 and longitude == 0) else Point(longitude, latitude)
        if point is not None:
            geometry = mapping(point)
            bbox = [longitude, latitude, longitude, latitude]
        else:
            # Fallback: the geometry of the country in `geocode`. It is the best
            # known extent of the event, not its location.
            geom_data = None
            if self.geocoder and data.geocode != "---":
                geom_data = self.geocoder.get_geometry_from_iso3(data.geocode, simplified=True)
            if not geom_data:
                logger.warning(f"GLIDE record {glide_id} has no coordinates and no country geometry. Skipping.")
                return None
            geometry = geom_data["geometry"]
            bbox = list(geom_data["bbox"])

        item = Item(
            id=glide_id,
            geometry=geometry,
            bbox=bbox,
            datetime=self.make_date(event_date),
            properties={
                # "title": humaran readable from event, location, year, month, day,
                "title": f"{data.event} in {data.location} on {data.year}, {data.month}, {data.day}",
                "description": data.comments,
                "source": data.source,
                "docid": data.docid,
                "status": data.status,
            },
        )

        # NOTE: Always a float or absent, never a string (GeoParquet needs one type per column)
        magnitude = parse_glide_magnitude(data.magnitude)
        if magnitude is not None:
            item.properties["magnitude"] = magnitude

        item.set_collection(self.get_event_collection())
        item.properties["roles"] = ["source", "event"]

        MontyExtension.add_to(item)
        monty = MontyExtension.ext(item)
        # Since there is no episode_number in glide data,
        # we set it to 1 as it is required to create the correlation id
        # in the method monty.compute_and_set_correlation_id(..)
        monty.src_event_id = str(data.number)
        monty.episode_number = 1
        monty.hazard_codes = self.get_hazard_codes(data.event, data.comments)
        monty.hazard_codes = self.hazard_profiles.get_canonical_hazard_codes(item)

        # Fallback when the iso3 is not available in property `geocode`
        country_code = []
        if data.geocode == "---":
            # `point` is always set here: a record with no coordinates and no
            # country code was skipped above.
            country_code = [self.geocoder.get_iso3_from_point(point)] if self.geocoder and point else []
        else:
            country_code = [data.geocode]
        monty.country_codes = country_code

        hazard_keywords = self.hazard_profiles.get_keywords(monty.hazard_codes)
        country_keywords = [data.geocode] if data.geocode else []
        item.properties["keywords"] = unique_in_order(hazard_keywords + country_keywords)

        monty.compute_and_set_correlation_id(hazard_profiles=self.hazard_profiles)

        item.add_link(Link("via", self.data_source.source_url, "application/json", "Glide Event Data"))
        item.add_asset(
            "report",
            Asset(
                href=f"https://www.glidenumber.net/glide/public/search/details.jsp?glide={data.docid}",
                media_type=mimetypes.types_map[".json"],
                title="Report",
            ),
        )

        return item

    def make_hazard_event_items(self, event_item: Item) -> Item:
        """Create hazard event items"""
        item = event_item.clone()
        item.id = item.id.replace(STAC_EVENT_ID_PREFIX, STAC_HAZARD_ID_PREFIX)
        item.set_collection(self.get_hazard_collection())
        item.properties["roles"] = ["source", "hazard"]

        monty = MontyExtension.ext(item)
        monty.hazard_codes = [self.hazard_profiles.get_undrr_2025_code(hazard_codes=monty.hazard_codes)]

        monty.hazard_detail = self.get_hazard_detail(item)

        return item

    def get_hazard_detail(self, item: Item) -> HazardDetail:
        """Get hazard detail"""
        magnitude = parse_glide_magnitude(item.properties.get("magnitude"))

        return HazardDetail(
            # NOTE: GLIDE uses 0 when the magnitude is unknown; -1 bypasses the validation
            severity_value=magnitude if magnitude else -1,
            severity_unit="glide",
            estimate_type=MontyEstimateType.PRIMARY,
        )

    def make_date(self, event_date: dict) -> datetime:
        """Generate a datetime object"""
        dt = datetime(**event_date)
        formatted_date = dt.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"

        date = datetime.fromisoformat(formatted_date.replace("Z", "+00:00"))
        return date

    def check_and_get_glide_events(self) -> list[Any]:
        """Validate the source fields"""
        glideset: list[Any] = self.data_source.get_data()["glideset"]
        if not glideset:
            logger.warning("No Glide data found in %s", self.data_source.get_source_url())
            return []
        return glideset
