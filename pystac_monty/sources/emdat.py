import json
import logging
import os
import typing
from dataclasses import dataclass
from datetime import datetime
from typing import List, Optional

import ijson
import pandas as pd
import pytz
from pystac import Item, Link
from shapely.geometry import Point, mapping

from pystac_monty.extension import (
    HazardDetail,
    ImpactDetail,
    MontyEstimateType,
    MontyExtension,
    MontyImpactExposureCategory,
    MontyImpactExposureCatgoryLabel,
    MontyImpactType,
    MontyImpactTypeLabel,
)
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
from pystac_monty.validators.em_dat import EmdatDataValidator

logger = logging.getLogger(__name__)

STAC_EVENT_ID_PREFIX = "emdat-event-"
STAC_HAZARD_ID_PREFIX = "emdat-hazard-"
STAC_IMPACT_ID_PREFIX = "emdat-impact-"

# Impact fields that EM-DAT gives in thousands of US dollars ("Total Damage ('000 US$)").
EMDAT_THOUSAND_USD_FIELDS = {"total_dam"}

# The text of each impact field in the title of its impact item.
EMDAT_IMPACT_FIELD_LABELS = {
    "total_deaths": "Total deaths",
    "no_injured": "Injured",
    "no_affected": "Affected",
    "no_homeless": "Homeless",
    "total_affected": "Total affected",
    "total_dam": "Total damage",
}

IMPACT_TYPE_LABELS = MontyImpactTypeLabel()
IMPACT_CATEGORY_LABELS = MontyImpactExposureCatgoryLabel()


@dataclass
class EMDATDataSource(MontyDataSourceV3):
    """EM-DAT data source that can handle both Excel files and pandas DataFrames"""

    df: pd.DataFrame
    file_path: str
    data_source: File | Memory

    def __init__(self, data: GenericDataSource, eoapi_url: str | None = None):
        super().__init__(root=data, eoapi_url=eoapi_url)

        def handle_file_data():
            if os.path.isfile(self.input_data.path):
                self.file_path = self.input_data.path

        def handle_memory_data():
            if isinstance(self.input_data.content, str):
                # If data is a string, assume it's Excel content
                self.df = pd.read_excel(self.input_data.content)
                rename_excel_df(self.df)
            elif isinstance(self.input_data.content, pd.DataFrame):
                self.df = self.input_data.content
                rename_excel_df(self.df)
            elif isinstance(self.input_data.content, dict):
                # If data is a dict, assume it's Json content
                data = self.input_data.content["data"]["public_emdat"]["data"]
                self.df = pd.DataFrame(data)
            else:
                raise ValueError("Data must be either Excel content (str) or pandas DataFrame or Json")

        def rename_excel_df(df: pd.DataFrame):
            df.rename(
                columns={
                    "DisNo.": "disno",
                    "Historic": "historic",
                    "Classification Key": "classif_key",
                    "Disaster Group": "group",
                    "Disaster Subgroup": "subgroup",
                    "Disaster Type": "type",
                    "Disaster Subtype": "subtype",
                    "External IDs": "external_ids",
                    "Event Name": "name",
                    "ISO": "iso",
                    "Country": "country",
                    "Subregion": "subregion",
                    "Region": "region",
                    "Location": "location",
                    "Origin": "origin",
                    "Associated Types": "associated_types",
                    "OFDA/BHA Response": "ofda_response",
                    "Appeal": "appeal",
                    "Declaration": "declaration",
                    "AID Contribution ('000 US$)": "aid_contribution",
                    "Magnitude": "magnitude",
                    "Magnitude Scale": "magnitude_scale",
                    "Latitude": "latitude",
                    "Longitude": "longitude",
                    "River Basin": "river_basin",
                    "Start Year": "start_year",
                    "Start Month": "start_month",
                    "Start Day": "start_day",
                    "End Year": "end_year",
                    "End Month": "end_month",
                    "End Day": "end_day",
                    "Total Deaths": "total_deaths",
                    "No. Injured": "no_injured",
                    "No. Affected": "no_affected",
                    "No. Homeless": "no_homeless",
                    "Total Affected": "total_affected",
                    "Reconstruction Costs ('000 US$)": "reconstr_dam",
                    "Reconstruction Costs, Adjusted ('000 US$)": "reconstr_dam_adj",
                    "Insured Damage ('000 US$)": "insur_dam",
                    "Insured Damage, Adjusted ('000 US$)": "insur_dam_adj",
                    "Total Damage ('000 US$)": "total_dam",
                    "Total Damage, Adjusted ('000 US$)": "total_dam_adj",
                    "CPI": "cpi",
                    "Admin Units": "admin_units",
                    "Entry Date": "entry_date",
                    "Last Update": "last_update",
                },
                inplace=True,
            )

        input_data_type = self.input_data.data_type
        match input_data_type:
            case DataType.FILE:
                handle_file_data()
            case DataType.MEMORY:
                handle_memory_data()
            case _:
                typing.assert_never(input_data_type)

    def get_data(self) -> pd.DataFrame | str:
        if self.input_data.data_type == DataType.FILE:
            return self.file_path
        return self.df

    def get_input_data_type(self) -> DataType:
        return self.input_data.data_type


class EMDATTransformer(MontyDataTransformer[EMDATDataSource]):
    """
    Transforms EM-DAT event data into STAC Items
    """

    hazard_profiles = MontyHazardProfiles()
    source_name = "emdat"
    source_doc = "docs/model/sources/EM-DAT/README.md"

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
            data = ijson.items(f, "data.public_emdat.data.item")

            self.transform_summary.mark_as_started()
            for row_dict in data:
                self.transform_summary.increment_rows()
                try:
                    data = EmdatDataValidator(**row_dict)
                    if self._skip_unmapped_row(data):
                        continue
                    if event_item := self.make_source_event_item(data):
                        hazard_item = self.make_hazard_event_item(event_item, data)
                        impact_items = self.make_impact_items(data, event_item)
                        all_items = [event_item, hazard_item] + impact_items
                        self.set_item_hrefs(items=all_items, eoapi_url=self.data_source.eoapi_url)
                        self.add_related_links(event_item=event_item, hazard_items=[hazard_item], impact_items=impact_items)
                        yield event_item
                        yield hazard_item
                        yield from impact_items
                    else:
                        self.transform_summary.increment_failed_rows()
                except Exception:
                    self.transform_summary.increment_failed_rows()
                    logger.warning("Failed to process EM-DAT data", exc_info=True)
            self.transform_summary.mark_as_complete()

    def get_stac_items_from_memory(self) -> typing.Generator[Item, None, None]:
        data = self.data_source.get_data()
        data = data.where(pd.notna(data), None)

        self.transform_summary.mark_as_started()
        for _, row in data.iterrows():
            self.transform_summary.increment_rows()
            row_dict = row.to_dict()
            try:
                data = EmdatDataValidator(**row_dict)
                if self._skip_unmapped_row(data):
                    continue
                if event_item := self.make_source_event_item(data):
                    hazard_item = self.make_hazard_event_item(event_item, data)
                    impact_items = self.make_impact_items(data, event_item)
                    all_items = [event_item, hazard_item] + impact_items
                    self.set_item_hrefs(items=all_items, eoapi_url=self.data_source.eoapi_url)
                    self.add_related_links(event_item=event_item, hazard_items=[hazard_item], impact_items=impact_items)
                    yield event_item
                    yield hazard_item
                    yield from impact_items
                else:
                    self.transform_summary.increment_failed_rows()

            except Exception:
                self.transform_summary.increment_failed_rows()
                logger.warning("Failed to process emdat", exc_info=True)
        self.transform_summary.mark_as_complete()

    def _skip_unmapped_row(self, row: EmdatDataValidator) -> bool:
        """Skip a row whose classification key has no UNDRR-ISC 2025 code.

        The row is counted as skipped, not as failed, and logged so that it can go to manual review.
        """
        if self.map_emdat_to_hazard_codes(row.classif_key):
            return False
        logger.warning(
            "EM-DAT record %s has no UNDRR-ISC 2025 code for classification key '%s'. No item is made (manual review).",
            row.disno,
            row.classif_key,
        )
        self.transform_summary.increment_skipped_rows()
        return True

    def make_source_event_item(self, row: EmdatDataValidator) -> Item | None:
        """Create a single event item from a DataFrame row"""

        # Create geometry from lat/lon if available
        # Try each geometry source in order of preference
        geometry = None
        bbox = None

        # 1. Try admin units first if geocoder is available
        if self.geocoder and row.admin_units:
            # FIXME: convert this to json str
            geom_data = self.geocoder.get_geometry_from_admin_units(
                json.dumps([unit.model_dump() for unit in row.admin_units]), simplified=True
            )
            if geom_data:
                geometry = geom_data["geometry"]
                bbox = geom_data["bbox"]

        # 2. Fall back to lat/lon if available
        if geometry is None and row.latitude is not None and row.longitude is not None:
            point = Point(row.longitude, row.latitude)
            geometry = mapping(point)
            bbox = [row.longitude, row.latitude, row.longitude, row.latitude]

        # 3. Finally, try country geometry if geocoder is available
        if geometry is None and self.geocoder and row.iso:
            geom_data = self.geocoder.get_geometry_from_iso3(row.iso, simplified=True)
            if geom_data:
                geometry = geom_data["geometry"]
                bbox = geom_data["bbox"]

        # 4. Finally, try country geometry if geocoder is available
        if geometry is None and self.geocoder and row.country:
            geom_data = self.geocoder.get_geometry_by_country_name(row.country, simplified=True)
            if geom_data:
                geometry = geom_data["geometry"]
                bbox = geom_data["bbox"]

        # Create event datetime
        start_date, end_date = self._create_datetimes(row)

        if not geometry:
            raise Exception("No geometry")

        # Create item
        item = Item(
            id=f"{STAC_EVENT_ID_PREFIX}{row.disno}",
            geometry=geometry,
            bbox=bbox,
            datetime=start_date,
            start_datetime=start_date,
            end_datetime=end_date,
            properties={
                "title": self._create_title_from_row(row),
                "description": self._create_description_from_row(row),
            },
        )

        # Add Monty extension
        MontyExtension.add_to(item)
        monty = MontyExtension.ext(item)
        monty.src_event_id = str(row.disno)
        monty.episode_number = 1  # EM-DAT doesn't have episodes
        monty.hazard_codes = self.map_emdat_to_hazard_codes(row.classif_key)
        monty.country_codes = [row.iso] if row.iso else []

        # Normalize to canonical trio (UNDRR 2025 + EM-DAT + GLIDE)
        monty.hazard_codes = self.hazard_profiles.get_canonical_hazard_codes(item)

        # Generate keywords for discoverability
        hazard_keywords = self.hazard_profiles.get_keywords(monty.hazard_codes)
        country_keywords = [row.country] if row.country else []
        item.properties["keywords"] = unique_in_order(hazard_keywords + country_keywords)

        monty.compute_and_set_correlation_id()

        # Set collection and roles
        item.set_collection(self.get_event_collection())
        item.properties["roles"] = ["source", "event"]

        # Add source link
        item.add_link(Link("via", f"https://public.emdat.be/data/{row.disno}", "text/html", "EM-DAT Event Data"))

        return item

    def make_hazard_event_item(self, event_item: Item, row: EmdatDataValidator) -> Item:
        """Create a hazard item from an event item"""
        hazard_item = event_item.clone()
        hazard_item.id = hazard_item.id.replace(STAC_EVENT_ID_PREFIX, STAC_HAZARD_ID_PREFIX)
        hazard_item.set_collection(self.get_hazard_collection())
        hazard_item.properties["roles"] = ["source", "hazard"]

        # Add hazard detail
        monty = MontyExtension.ext(hazard_item)
        monty.hazard_codes = [self.hazard_profiles.get_undrr_2025_code(hazard_codes=monty.hazard_codes)]

        if row is not None:
            monty.hazard_detail = self._create_hazard_detail(
                hazard_item,
                row,
            )

        return hazard_item

    def make_impact_items(self, row: EmdatDataValidator, event_item: Item) -> List[Item]:
        """Create impact items from a single row"""
        impact_items = []
        impact_fields = {
            "total_deaths": (MontyImpactExposureCategory.ALL_PEOPLE, MontyImpactType.DEATH),
            "no_injured": (MontyImpactExposureCategory.ALL_PEOPLE, MontyImpactType.INJURED),
            # NOTE: EM-DAT "No. Affected" is the people who need immediate assistance. "Total Affected"
            # is the sum of "No. Injured", "No. Affected" and "No. Homeless".
            "no_affected": (MontyImpactExposureCategory.ALL_PEOPLE, MontyImpactType.DIRECTLY_AFFECTED),
            "no_homeless": (MontyImpactExposureCategory.ALL_PEOPLE, MontyImpactType.TOTAL_DISPLACED_PERSONS),
            "total_affected": (MontyImpactExposureCategory.ALL_PEOPLE, MontyImpactType.TOTAL_AFFECTED),
            "total_dam": (MontyImpactExposureCategory.GLOBAL_CURRENCY, MontyImpactType.LOSS_COST),
        }

        for field, (category, impact_type) in impact_fields.items():
            value = getattr(row, field, None)
            if value and float(value) > 0:
                impact_item = self._create_impact_item(row, field, category, impact_type, event_item)
                if impact_item:
                    impact_items.append(impact_item)

        return impact_items

    def _create_impact_item(
        self,
        row: EmdatDataValidator,
        # FIXME: Make this type script
        field: typing.Literal["total_deaths", "no_injured", "no_affected", "total_affected", "total_dam"],
        category: MontyImpactExposureCategory,
        impact_type: MontyImpactType,
        event_item: Item,
    ) -> Optional[Item]:
        """Create a single impact item"""
        try:
            base_item = event_item
            if not base_item:
                return None

            impact_item = base_item.clone()
            impact_item.properties["title"] = f"{base_item.properties['title']} - {EMDAT_IMPACT_FIELD_LABELS[field]}"
            # The keywords of the event, then the labels of the impact type and of the exposure category
            impact_item.properties["keywords"] = unique_in_order(
                base_item.properties.get("keywords", []) + [IMPACT_TYPE_LABELS[impact_type], IMPACT_CATEGORY_LABELS[category]]
            )
            impact_item.id = f"{STAC_IMPACT_ID_PREFIX}{row.disno}-{field.lower().replace(' ', '-')}"
            impact_item.set_collection(self.get_impact_collection())
            impact_item.properties["roles"] = ["source", "impact"]

            monty = MontyExtension.ext(impact_item)
            value: float | None = getattr(row, field, None)

            if not value:
                return None

            unit = "count"
            if field in EMDAT_THOUSAND_USD_FIELDS:
                # NOTE: EM-DAT gives these columns in thousands of US dollars
                value = float(value) * 1000
                unit = "USD"

            monty.impact_detail = ImpactDetail(
                category=category,
                type=impact_type,
                value=value,
                unit=unit,
                estimate_type=MontyEstimateType.PRIMARY,
            )

            return impact_item
        except Exception:
            logger.warning("Error creating impact item for field %s", field, exc_info=True)
            return None

    def _create_datetimes(self, row: EmdatDataValidator) -> typing.Tuple[datetime | None, datetime | None]:
        """Create datetime object from EM-DAT date fields"""
        start_year = row.start_year or None
        start_month = row.start_month or 1
        start_day = row.start_day or 1
        end_year = row.end_year or None
        end_month = row.end_month or 1
        end_day = row.end_day or 1

        if start_year:
            start_dt = datetime(start_year, start_month, start_day)
            if end_year:
                end_dt = datetime(end_year, end_month, end_day)
                # Missing month/day are filled with 1, so re-check the order after the fill-up
                if start_dt > end_dt:
                    raise ValueError(f"Start date {start_dt.date()} cannot be later than end date {end_dt.date()}.")
                return pytz.utc.localize(start_dt), pytz.utc.localize(end_dt)

            return pytz.utc.localize(start_dt), None
        return (None, None)

    def _create_hazard_detail(self, item: Item, row: EmdatDataValidator) -> HazardDetail:
        """Create hazard detail from row data"""
        # First map EM-DAT classification to UNDRR-ISC codes

        return HazardDetail(
            severity_value=row.magnitude or -1,  # Use -1 to avoid schema validation fail for null values
            severity_unit=row.magnitude_scale or "emdat",
            estimate_type=MontyEstimateType.PRIMARY,
        )

    def _create_title_from_row(self, row: EmdatDataValidator) -> Optional[str]:
        """Give the title of the event: the EM-DAT Event Name, or a generated text, then the date.

        Most EM-DAT records have no Event Name. The generated text is the disaster
        subtype (or the type when there is no subtype) and the country. The title
        ends with the month and year of the start, in the same form as the
        description: "Flood (General) in Spain of October 2024",
        "Hurricane 'Milton' of October 2024".
        """
        name = row.name.strip() if isinstance(row.name, str) else ""
        hazard = row.subtype or row.type
        if name:
            title = name
        elif hazard:
            title = f"{hazard} in {row.country}" if row.country else hazard
        else:
            return "N/A"

        date = self._create_month_year_text(row)
        return f"{title} of {date}" if date else title

    @staticmethod
    def _create_month_year_text(row: EmdatDataValidator) -> Optional[str]:
        """Give the start of the disaster as text: 'October 2024', or '2024' when EM-DAT gives no month."""
        if not row.start_year:
            return None
        if row.start_month:
            try:
                return datetime(int(row.start_year), int(row.start_month), 1).strftime("%B %Y")
            except ValueError:
                pass
        return str(int(row.start_year))

    def _create_description_from_row(self, row: EmdatDataValidator) -> str:
        """Create a description from row data"""
        components = []

        # Add disaster type
        if row.type:
            components.append(row.type)
            if row.subtype and row.type != row.subtype:
                components.append(f"({row.subtype})")

        # Add location info
        locations = []
        if row.location:
            locations.append(row.location)
        if row.country:
            locations.append(row.country)
        if locations:
            components.append("in")
            components.append(", ".join(locations))

        # Add date
        date_str = self._create_month_year_text(row)
        if date_str:
            components.extend(["of", date_str])

        return " ".join(components) if components else "Unnamed Event"

    def map_emdat_to_hazard_codes(self, classification_key: str) -> List[str]:
        """
        Map EMDAT disaster type names to standard hazard codes.
        Returns codes in order: [UNDRR-ISC 2025, EM-DAT, GLIDE]

        The UNDRR-ISC 2025 code is the reference classification for the Monty extension.
        All three codes are included for maximum interoperability.

        **Important 2025 Updates:**
        - Earthquake: Consolidated to single code GH0101 (was GH0001-GH0005)
        - Cyclone: Consolidated to single code MH0309 (was MH0030-MH0032)
        - Tsunami: Reclassified from Geological to Meteorological (MH0705)

        Args:
            classification_key: EMDAT classification key (e.g., 'nat-met-sto-sev', 'nat-hyd-flo-fla')

        Returns:
            List of classification codes [2025, EM-DAT, GLIDE]
        """

        # EMDAT hazards classification mapping to UNDRR-ISC 2025 codes

        # These EM-DAT keys are left out because their UNDRR-ISC 2025 codes are missing:
        # - nat-geo-env-coa
        # - mix-mix-mix-mix
        # - tec-mis-exp-exp
        # - tec-ind-col-col
        mapping = {
            "nat-met-sto-sev": ["MH0103", "nat-met-sto-sev", "ST"],
            "nat-met-sto-lig": ["MH0102", "nat-met-sto-lig", "ST"],
            "nat-met-sto-sto": ["MH0103", "nat-met-sto-sto", "ST"],
            "nat-hyd-flo-coa": ["MH0601", "nat-hyd-flo-coa", "FL"],
            "nat-hyd-flo-fla": ["MH0603", "nat-hyd-flo-fla", "FF"],
            "nat-hyd-flo-riv": ["MH0604", "nat-hyd-flo-riv", "FL"],
            "nat-hyd-flo-flo": ["MH0600", "nat-hyd-flo-flo", "FL"],
            "nat-hyd-flo-ice": ["MH0608", "nat-hyd-flo-ice", "FL"],
            "nat-cli-glo-glo": ["MH0607", "nat-cli-glo-glo", "FL"],
            "nat-met-sto-san": ["MH0201", "nat-met-sto-san", "VW"],
            "nat-met-fog-fog": ["MH0202", "nat-met-fog-fog", "OT"],
            "nat-hyd-wav-rog": ["MH0701", "nat-hyd-wav-rog", "OT"],
            "nat-hyd-wav-sei": ["MH0702", "nat-hyd-wav-sei", "OT"],
            "nat-met-sto-sur": ["MH0703", "nat-met-sto-sur", "SS"],
            "nat-geo-ear-tsu": ["MH0705", "nat-geo-ear-tsu", "TS"],
            "nat-met-sto-tro": ["MH0309", "nat-met-sto-tro", "TC"],
            "nat-met-sto-ext": ["MH0307", "nat-met-sto-ext", "EC"],
            "nat-met-sto-bli": ["MH0403", "nat-met-sto-bli", "OT"],
            "nat-cli-dro-dro": ["MH0401", "nat-cli-dro-dro", "DR"],
            "nat-met-sto-hai": ["MH0404", "nat-met-sto-hai", "ST"],
            "nat-met-ext-col": ["MH0502", "nat-met-ext-col", "CW"],
            "nat-met-ext-sev": ["MH0502", "nat-met-ext-sev", "OT"],
            "nat-met-ext-hea": ["MH0501", "nat-met-ext-hea", "HT"],
            "nat-geo-mmd-ava": ["MH0801", "nat-geo-mmd-ava", "AV"],
            "nat-hyd-mmw-ava": ["MH0801", "nat-hyd-mmw-ava", "AV"],
            "nat-hyd-mmw-mud": ["GH0303", "nat-hyd-mmw-mud", "MS"],
            "nat-met-sto-der": ["MH0302", "nat-met-sto-der", "VW"],
            "nat-met-sto-tor": ["MH0305", "nat-met-sto-tor", "TO"],
            "nat-ext-imp-air": ["ET0201", "nat-ext-imp-air", "OT"],
            "nat-ext-spa-geo": ["ET0101", "nat-ext-spa-geo", "OT"],
            "nat-ext-imp-col": ["ET0203", "nat-ext-imp-col", "OT"],
            "nat-ext-spa-rad": ["ET0103", "nat-ext-spa-rad", "OT"],
            "nat-ext-spa-sho": ["ET0204", "nat-ext-spa-sho", "OT"],
            "nat-geo-ear-gro": ["GH0101", "nat-geo-ear-gro", "EQ"],
            "nat-geo-mmd-lan": ["GH0300", "nat-geo-mmd-lan", "LS"],
            "nat-geo-vol-lav": ["GH0201", "nat-geo-vol-lav", "VO"],
            "nat-geo-vol-ash": ["GH0202", "nat-geo-vol-ash", "VO"],
            "nat-geo-vol-pyr": ["GH0203", "nat-geo-vol-pyr", "VO"],
            "nat-geo-vol-lah": ["GH0204", "nat-geo-vol-lah", "VO"],
            "nat-geo-vol-vol": ["GH0201", "nat-geo-vol-vol", "VO"],
            "nat-geo-env-slr": ["EN0303", "nat-geo-env-slr", "OT"],
            "nat-cli-wil-wil": ["EN0205", "nat-cli-wil-wil", "WF"],
            "nat-cli-wil-for": ["EN0205", "nat-cli-wil-for", "WF"],
            "nat-cli-wil-lan": ["EN0205", "nat-cli-wil-lan", "WF"],
            "nat-geo-env-des": ["EN0206", "nat-geo-env-des", "OT"],
            "nat-geo-env-soi": ["GH0403", "nat-geo-env-soi", "OT"],
            "tec-ind-rad-rad": ["TL0601", "tec-ind-rad-rad", "AC"],
            "tec-mis-col-col": ["TL0201", "tec-mis-col-col", "AC"],
            "tec-ind-ind-ind": ["TL0309", "tec-ind-ind-ind", "AC"],
            "tec-ind-exp-exp": ["TL0304", "tec-ind-exp-exp", "AC"],
            "tec-ind-che-che": ["TL0301", "tec-ind-che-che", "AC"],
            "tec-ind-fir-fir": ["TL0305", "tec-ind-fir-fir", "FR"],
            "tec-tra-air-air": ["TL0401", "tec-tra-air-air", "AC"],
            "tec-tra-wat-wat": ["TL0403", "tec-tra-wat-wat", "AC"],
            "tec-tra-rai-rai": ["TL0404", "tec-tra-rai-rai", "AC"],
            "tec-tra-roa-roa": ["TL0405", "tec-tra-roa-roa", "AC"],
            "nat-geo-env-sed": ["GH0405", "nat-geo-env-sed", "OT"],
            "nat-bio-epi-dis": ["BI0101", "nat-bio-epi-dis", "EP"],
            "nat-bio-inf-loc": ["BI0402", "nat-bio-inf-loc", "IN"],
            "tec-ind-oil-oil": ["TL0301", "tec-ind-oil-oil", "AC"],
            "nat-geo-mmd-sub": ["GH0308", "nat-geo-mmd-sub", "OT"],
            "nat-hyd-mmw-lan": ["GH0304", "nat-hyd-mmw-lan", "LS"],
            "tec-mis-fir-fir": ["TL0305", "tec-mis-fir-fir", "FR"],
        }

        # A key that is not in the mapping gives no code: the transformer skips its row.
        return mapping.get(classification_key, [])
