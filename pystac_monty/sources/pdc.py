import json
import logging
import os
import re
import typing
import unicodedata
from datetime import datetime
from enum import Enum
from typing import Any, Generator, List, Optional, Union

import pytz
from markdownify import markdownify as md
from pydantic import BaseModel, ValidationError
from pystac import Asset, Item
from pystac.utils import datetime_to_str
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
from pystac_monty.geocoding import MontyGeoCoder
from pystac_monty.hazard_profiles import MontyHazardProfiles
from pystac_monty.sources.common import (
    DataType,
    GenericDataSource,
    MontyDataSourceV3,
    MontyDataTransformer,
    PDCDataSourceType,
)
from pystac_monty.sources.utils import unique_in_order
from pystac_monty.validators.pdc import AdminData, ExposureDetailValidator, HazardEventValidator

logger = logging.getLogger(__name__)
# Constants

STAC_EVENT_ID_PREFIX = "pdc-event-"
STAC_HAZARD_ID_PREFIX = "pdc-hazard-"
STAC_IMPACT_ID_PREFIX = "pdc-impact-"

# The text of each impact field in the title of its impact item.
PDC_IMPACT_FIELD_LABELS = {
    ("population", "total0_4"): "Population aged 0 to 4",
    ("population", "total5_9"): "Population aged 5 to 9",
    ("population", "total10_14"): "Population aged 10 to 14",
    ("population", "total15_19"): "Population aged 15 to 19",
    ("population", "total20_24"): "Population aged 20 to 24",
    ("population", "total25_29"): "Population aged 25 to 29",
    ("population", "total30_34"): "Population aged 30 to 34",
    ("population", "total35_39"): "Population aged 35 to 39",
    ("population", "total40_44"): "Population aged 40 to 44",
    ("population", "total45_49"): "Population aged 45 to 49",
    ("population", "total50_54"): "Population aged 50 to 54",
    ("population", "total55_59"): "Population aged 55 to 59",
    ("population", "total60_64"): "Population aged 60 to 64",
    ("population", "total65_Plus"): "Population aged 65 and over",
    ("population", "total"): "Total population",
    ("population", "households"): "Households",
    ("capital", "total"): "Total capital",
    ("capital", "school"): "School capital",
    ("capital", "hospital"): "Hospital capital",
}

# --- Real events only ----------------------------------------------------------------------
# `category_ID` is one of EVENT, EXERCISE, RESPONSE and OTHER. PDC confirmed (2 December 2026,
# IFRCGo/monty-stac-extension#257) that only EVENT is a real hazard. A record of another
# category gives no item, and it is counted as skipped.
PDC_EVENT_CATEGORY = "EVENT"

# NOTE: PDC has no observed end of a hazard. `end_Date` can be a real end, an estimate of the
# source, or a placeholder that PDC moves at each update, and no field says which one it is.
# In STAC, `end_datetime` is the end of the hazard, so `end_Date` does not go there. When
# `autoexpire` is `Y`, `end_Date` is the time when the record expires in the PDC system: this is
# the `expires` field of the timestamps extension. When `autoexpire` is `N`, a person closes the
# record and `end_Date` is a far-future placeholder (about the year 2200), so it is not written.
TIMESTAMPS_EXTENSION = "https://stac-extensions.github.io/timestamps/v1.1.0/schema.json"
PDC_AUTOEXPIRE_YES = "Y"

# --- Alert level ---------------------------------------------------------------------------
# PDC has no number for the severity of a hazard. `severity_ID` is an ordered list of four alert
# levels (PDC, 2 December 2026, IFRCGo/monty-stac-extension#257). The hazard item gives the rank
# of the level, because the schema requires a number. The rank is ordinal: it is not a measure of
# the hazard, and it is not comparable with the severity of another source.
PDC_ALERT_LEVEL_RANKS = {"INFORMATION": 1, "ADVISORY": 2, "WATCH": 3, "WARNING": 4}
PDC_ALERT_LEVEL_UNIT = "PDC alert level (rank 1 to 4)"
# The value for a `severity_ID` that is not one of the four levels
PDC_ALERT_LEVEL_NOT_RANKED = 0

# --- Observed hazard or warning (temporary rule) -------------------------------------------
# PDC publishes observed hazards (an earthquake that occurred, a fire that a satellite detected)
# and warnings (an agency or a model says that a hazard is expected or possible) with the same
# fields: `severity_ID`, `category_ID` and `status` do not tell them apart. Monty has no field
# for a forecast yet (IFRCGo/monty-stac-extension Discussion 110). Until it has one, the
# transformer keeps only the observed hazards.
#
# The only signal is the first sentence of `description`, which PDC writes from one template
# for each product. The patterns below come from 197 real records (floods, wildfires,
# earthquakes, tropical cyclones, one landslide, one volcano). A record that agrees with no
# pattern is `unknown`: it is skipped and counted, so a new PDC template shows as a count
# that rises and not as wrong data.
PDC_OBSERVED = "observed"
PDC_WARNING = "warning"
PDC_UNKNOWN = "unknown"

# Issuers whose records are observations, although the first sentence uses the warning wording.
PDC_OBSERVED_ISSUERS = ("national bushfire extents",)

PDC_OBSERVED_PATTERNS = (
    r"\bhas occurred\b",  # An earthquake ... has occurred ... as reported by ...
    r"\bhas been observed\b",  # Significant wildfire activity has been observed in ...
    r"\bhas been detected\b",  # A Potential Large and/or Intense Wildfire has been detected
    r"\breports? \w+ activity\b",  # NIFC reports Wildfire activity
    r"\b(has|have) been reported\b",  # Volcanic activity has been reported; Flooding has been reported
)

PDC_WARNING_PATTERNS = (
    r"\bforecast has been issued\b",  # A tropical cyclone forecast has been issued by ...
    r"\bhas been indicated by\b",  # A Landslide Warning has been indicated by the ... Model
    r"\b(has|have) issued\b",  # NWS ... has issued a Flood Watch
    r"\b(was|were|has been|have been) issued\b",  # A ... Flood Warning was issued
)


def classify_pdc_hazard(
    description: Optional[str],
    start_ms: Optional[float] = None,
    create_ms: Optional[float] = None,
) -> tuple[str, str]:
    """Tell if a PDC hazard record is an observed hazard or a warning.

    Returns the status (`observed`, `warning` or `unknown`) and the rule that gave it.

    The status comes from the first sentence of *description*. A start (*start_ms*) after the
    creation of the record (*create_ms*) is a sure sign of a warning, so it changes an
    `observed` or `unknown` status to `warning`. The reverse is not true: most warnings start
    on the day of their creation.
    """
    first_sentence = (description or "").strip().split("\n")[0].lower()
    status, rule = PDC_UNKNOWN, "no pattern"

    if any(issuer in first_sentence for issuer in PDC_OBSERVED_ISSUERS):
        status, rule = PDC_OBSERVED, "issuer"
    else:
        for pattern in PDC_OBSERVED_PATTERNS:
            if re.search(pattern, first_sentence):
                status, rule = PDC_OBSERVED, pattern
                break
        else:
            for pattern in PDC_WARNING_PATTERNS:
                if re.search(pattern, first_sentence):
                    status, rule = PDC_WARNING, pattern
                    break

    if status != PDC_WARNING and start_ms is not None and create_ms is not None and start_ms > create_ms:
        return PDC_WARNING, f"start after creation (the text gave: {status})"
    return status, rule


# Heat or cold (EXTREMETEMPERATURE)
# The name is read first, because the description of a heat record can contain a cold word (for
# example "a cold front will end the heat") and the reverse. The description is read only when
# the name gives no result. If it has words of both kinds or of neither, no item is made.
PDC_EXTREME_TEMPERATURE = "EXTREMETEMPERATURE"
PDC_HEAT = "heat"
PDC_COLD = "cold"

PDC_COLD_PATTERN = re.compile(r"\b(cold|freeze|freezing|(wind ?)?chill|winter)", re.IGNORECASE)
PDC_HEAT_PATTERN = re.compile(r"\b(heat|hot\b)", re.IGNORECASE)

PDC_EXTREME_TEMPERATURE_CODES = {
    PDC_HEAT: ["MH0501", "nat-met-ext-hea", "HT"],
    PDC_COLD: ["MH0502", "nat-met-ext-col", "CW"],
}


def classify_pdc_temperature(hazard_name: Optional[str], description: Optional[str]) -> Optional[str]:
    """Tell if a PDC EXTREMETEMPERATURE record is about heat or cold.

    Reads *hazard_name* first, and *description* only when the name has words of both kinds
    or of neither kind. Returns `heat` or `cold`, or None when the description does not tell
    either.
    """
    for text in (hazard_name or "", description or ""):
        is_cold = bool(PDC_COLD_PATTERN.search(text))
        is_heat = bool(PDC_HEAT_PATTERN.search(text))
        if is_cold != is_heat:
            return PDC_COLD if is_cold else PDC_HEAT
    return None


IMPACT_TYPE_LABELS = MontyImpactTypeLabel()
IMPACT_CATEGORY_LABELS = MontyImpactExposureCatgoryLabel()

# PDC hazard types for which HIPs 2025 has no code at the granularity that PDC states.
# A hazard item must have one UNDRR-ISC 2025 code, so no item is made for these types.
# A specific code would add precision that PDC does not give.
PDC_TYPES_WITHOUT_UNDRR_2025_CODE = {
    "ACCIDENT": "general accident; the Technological family has no general code",
    "COMBAT": "the type does not say if the conflict is international (SO0101) or not (SO0102)",
    "CYBER": "the Cyberhazards cluster has no general code",
    "HIGHSURF": "HIPs 2025 has no code for wave action",
    "MANMADE": "general man-made hazard; the Technological family has no general code",
    "MARINE": "the Marine-related cluster has no general code",
    "OCCURRENCE": "the type has no hazard meaning",
    "WEAPONS": "the type does not say which weapon or which use",
}


# --- BIOMEDICAL: the disease from the title ---------------
# PDC's BIOMEDICAL type holds disease outbreaks, air quality, water contamination and other
# health notices. PDC has no disease field, so the transformer reads the disease from
# `hazard_Name`. Only disease outbreaks get an item:
#
# - a title about air quality, water or smoke gets no item, even with a disease word in it;
# - a title with a disease of the tuple below gets that disease's UNDRR-ISC 2025 code;
# - a title with an outbreak word and no disease of the table gets the general code;
# - any other title (air quality, water contamination, "Health - ...", ash, ...) gets no item.
#
# Each skipped title and each general-code title is logged, so a new disease or a new naming
# by PDC shows after each run.
#
# Codes: [UNDRR-ISC 2025, EM-DAT, GLIDE]. GLIDE is `EP` (epidemic) for every disease. The
# EM-DAT key is the epidemic subtype of the pathogen: viral, bacterial or parasitic.
PDC_EMDAT_VIRAL = "nat-bio-epi-vir"
PDC_EMDAT_BACTERIAL = "nat-bio-epi-bac"
PDC_EMDAT_PARASITIC = "nat-bio-epi-par"
PDC_EMDAT_DISEASE = "nat-bio-epi-dis"
PDC_GLIDE_EPIDEMIC = "EP"

# (disease, pattern on the lowercase title, UNDRR-ISC 2025 code, EM-DAT key).
# The patterns accept the misspellings found in PDC's titles ("Denue", "Malaira", "Diptheria").
PDC_BIOMEDICAL_DISEASES: tuple[tuple[str, str, str, str], ...] = (
    ("Cholera", r"\bcholera\b", "BI0204", PDC_EMDAT_BACTERIAL),
    ("Dengue", r"\bdeng?ue\b", "BI0207", PDC_EMDAT_VIRAL),
    ("Measles", r"\bmeasles\b", "BI0221", PDC_EMDAT_VIRAL),
    ("Ebola", r"\bebola\b", "BI0209", PDC_EMDAT_VIRAL),
    ("Mpox", r"\b(?:m|monkey)pox\b", "BI0224", PDC_EMDAT_VIRAL),
    ("Yellow Fever", r"\byellow fever\b", "BI0241", PDC_EMDAT_VIRAL),
    ("COVID-19", r"\bcovid\b|\bsars-cov-2\b", "BI0205", PDC_EMDAT_VIRAL),
    ("Lassa Fever", r"\blassa\b", "BI0215", PDC_EMDAT_VIRAL),
    ("Marburg", r"\bmarburg\b", "BI0220", PDC_EMDAT_VIRAL),
    ("MERS", r"\bmers\b|\bmiddle east respiratory syndrome\b", "BI0223", PDC_EMDAT_VIRAL),
    ("Chikungunya", r"\bchikungunya\b", "BI0203", PDC_EMDAT_VIRAL),
    ("Zika", r"\bzika\b", "BI0242", PDC_EMDAT_VIRAL),
    ("Malaria", r"\bmalaria\b|\bmalaira\b", "BI0219", PDC_EMDAT_PARASITIC),
    ("Meningitis", r"\bmeningitis\b|\bmeningococcal\b", "BI0222", PDC_EMDAT_BACTERIAL),
    ("Nipah", r"\bnipah\b", "BI0113", PDC_EMDAT_VIRAL),  # Zoonotic Diseases: no code for Nipah
    ("Plague", r"\bplague\b", "BI0228", PDC_EMDAT_BACTERIAL),
    ("Avian Influenza", r"\bavian influenza\b|\bbird flu\b|\bh5n1\b", "BI0245", PDC_EMDAT_VIRAL),
    ("Diphtheria", r"\bdiph?theria\b", "BI0208", PDC_EMDAT_BACTERIAL),
    ("Pertussis", r"\bpertussis\b|\bwhooping cough\b", "BI0227", PDC_EMDAT_BACTERIAL),
    ("Foot-and-Mouth Disease", r"\bfoot\W+and\W+mouth\b", "BI0306", PDC_EMDAT_VIRAL),  # animal disease
    ("Oropouche", r"\boropouche\b", "BI0108", PDC_EMDAT_VIRAL),  # Vector Borne Diseases: no code for Oropouche
    ("Scabies", r"\bscabies\b", "BI0105", PDC_EMDAT_PARASITIC),  # Neglected Tropical Diseases: no code for scabies
)

# A title with one of these and no disease gets the general code. The words come
# from the decision on #257;
PDC_BIOMEDICAL_GENERAL_PATTERN = (
    r"\boutbreaks?\b|\bvirus\b|\bfever\b|\bdiseases?\b|\binfections?\b|\bsyndrome\b|\blegionell\w*|\bcluster of deaths\b"
)
PDC_BIOMEDICAL_GENERAL_CODES = ["BI0101", PDC_EMDAT_DISEASE, PDC_GLIDE_EPIDEMIC]

# A title with one of these is not a disease outbreak and gets no item, even when it has a
# disease or an outbreak word (eg: "Drinking Water Advisory - E. coli infection"). Air quality
# is out of scope until PDC has its own type for it (then EN0103); water contamination has no
# UNDRR-ISC 2025 code.
PDC_BIOMEDICAL_EXCLUDED_PATTERN = (
    r"\bair quality\b|\bwater contamination\b|\bdrinking water\b|\bwater quality\b|\bhaze\b|\bsmoke\b"
)


def map_pdc_biomedical_title(title: Optional[str]) -> tuple[Optional[List[str]], str]:
    """Give the hazard codes of a PDC BIOMEDICAL hazard from its title.

    Returns the codes ([UNDRR-ISC 2025, EM-DAT, GLIDE]) and the name of what was found: a
    disease of `PDC_BIOMEDICAL_DISEASES`, `general`, `excluded` or `none`. The codes are None
    for `excluded` (a title of `PDC_BIOMEDICAL_EXCLUDED_PATTERN`) and `none` (no disease and no
    outbreak word): the title is not a disease outbreak and no item is made.

    Note: When the title names more than one disease, the first one in the title is used: a hazard
    item has one UNDRR-ISC 2025 code.
    """
    # NFKD splits an accented letter into the letter and its accent; dropping the accents lets
    # the ASCII patterns match an accented spelling (eg: "Choléra"). Other characters, such as
    # the non-breaking hyphen of "Foot‑and‑Mouth", stay and are matched by `\W`.
    decomposed = unicodedata.normalize("NFKD", title or "")
    text = "".join(char for char in decomposed if not unicodedata.combining(char)).lower()
    if re.search(PDC_BIOMEDICAL_EXCLUDED_PATTERN, text):
        return None, "excluded"
    first: tuple[int, str, str, str] | None = None
    for disease, pattern, undrr_code, emdat_key in PDC_BIOMEDICAL_DISEASES:
        match = re.search(pattern, text)
        if match and (first is None or match.start() < first[0]):
            first = (match.start(), disease, undrr_code, emdat_key)
    if first:
        _, disease, undrr_code, emdat_key = first
        return [undrr_code, emdat_key, PDC_GLIDE_EPIDEMIC], disease
    if re.search(PDC_BIOMEDICAL_GENERAL_PATTERN, text):
        return list(PDC_BIOMEDICAL_GENERAL_CODES), "general"
    return None, "none"


class PDCHazard(BaseModel):
    type: str
    data: GenericDataSource


class PDCExposureDetail(BaseModel):
    type: str
    data: GenericDataSource


class PDCGeojson(BaseModel):
    type: str
    data: GenericDataSource


class PDCSourceType(Enum):
    HAZARD = "hazard"
    EXPOSURE_DETAIL = "exposure_detail"
    GEOJSON = "geojson"


class PDCDataSource(MontyDataSourceV3):
    type: PDCSourceType
    source_url: str
    uuid: str
    hazard_file_path: str
    exposure_detail_file_paths: List[str]
    geojson_path: str
    hazard_data: Union[str, dict]
    exposure_detail_data: List[dict]

    def __init__(self, data: PDCDataSourceType, eoapi_url: str | None = None):
        super().__init__(root=data, eoapi_url=eoapi_url)
        self.source_url = data.source_url
        self.uuid = data.uuid
        self.geojson_path = data.geojson_path
        self.exposure_detail_file_paths = []
        self.exposure_detail_data = []

        def handle_file_data():
            if os.path.isfile(data.hazard_data.path):
                self.hazard_file_path = data.hazard_data.path
            else:
                raise ValueError("File path does not exist")

            for exposure_detail_data in data.exposure_detail_data:
                if exposure_detail_data.data_type != DataType.FILE:
                    continue
                if os.path.isfile(exposure_detail_data.path):
                    self.exposure_detail_file_paths.append(exposure_detail_data.path)
                else:
                    raise ValueError("File path does not exist")

        def handle_memory_data(): ...

        input_data_type = data.hazard_data.data_type
        match input_data_type:
            case DataType.FILE:
                handle_file_data()
            case DataType.MEMORY:
                handle_memory_data()
            case _:
                typing.assert_never(input_data_type)

    def get_hazard_data(self) -> typing.Union[dict, str]:
        if self.root.hazard_data.data_type == DataType.FILE:
            with open(self.hazard_file_path, "r", encoding="utf-8") as f:
                self.hazard_data = json.loads(f.read())
        return self.hazard_data

    def get_exposure_detail_data(self) -> List[dict]:
        """Get all the exposure details (snapshots) of the hazard"""
        # NOTE: Each exposure detail has its own data type (independent of the hazard data)
        exposure_detail_data = []
        for exposure_detail in self.root.exposure_detail_data:
            if exposure_detail.data_type == DataType.FILE:
                with open(exposure_detail.path, "r", encoding="utf-8") as f:
                    exposure_detail_data.append(json.loads(f.read()))
            else:
                content = exposure_detail.content
                exposure_detail_data.append(json.loads(content) if isinstance(content, (str, bytes)) else content)
        self.exposure_detail_data = exposure_detail_data
        return self.exposure_detail_data

    def get_input_data_type(self) -> DataType:
        return self.root.hazard_data.data_type

    def get_source_url(self) -> str:
        return self.source_url

    def get_uuid(self) -> str:
        return self.uuid


class PDCTransformer(MontyDataTransformer):
    """Transform the source data into the STAC items"""

    hazard_profiles = MontyHazardProfiles()
    source_name = "pdc"
    source_doc = "docs/model/sources/PDC/README.md"

    def __init__(self, pdc_data_src: PDCDataSource, geocoder: MontyGeoCoder):
        super().__init__(pdc_data_src, geocoder)
        self.uuid = pdc_data_src.uuid
        self.hazards_data = pdc_data_src.get_hazard_data()
        self.exposure_details = pdc_data_src.get_exposure_detail_data()
        self.geojson_path = pdc_data_src.geojson_path

        # NOTE Setting 1 to the episode_number as it is missing in the source data.

        self.episode_number = 1
        self.hazard_data = self._get_hazard_data()

    # Temporary rule: make items only for observed hazards (see `classify_pdc_hazard`).
    # Set to False to make items for all the hazards, as before.
    observed_only: bool = True
    # The status that `classify_pdc_hazard` gave to the hazard of the last run
    observation_status: Optional[str] = None

    def _get_hazard_data(self):
        """Get a single hazard data"""
        for item in self.hazards_data:
            if item["uuid"] == self.uuid:
                return item
        return {}

    def make_items(self):
        return list(self.get_stac_items())

    def get_stac_items(self) -> Generator[Item, None, None]:
        """Creates the STAC Items"""

        self.transform_summary.mark_as_started()

        hazard_item = self._get_hazard_data()
        if hazard_item:
            self.transform_summary.increment_rows()
            try:
                pdc_hazard_data = HazardEventValidator(**hazard_item)
                if pdc_hazard_data.category_ID.strip().upper() != PDC_EVENT_CATEGORY:
                    logger.info(
                        "PDC hazard %s has the category %s, not %s. No item is made.",
                        pdc_hazard_data.hazard_ID,
                        pdc_hazard_data.category_ID,
                        PDC_EVENT_CATEGORY,
                    )
                    self.transform_summary.increment_skipped_rows()
                    self.transform_summary.mark_as_complete()
                    return
                if not self._is_in_scope(pdc_hazard_data):
                    self.transform_summary.increment_skipped_rows()
                    self.transform_summary.mark_as_complete()
                    return
                self.observation_status, rule = classify_pdc_hazard(
                    pdc_hazard_data.description,
                    start_ms=float(pdc_hazard_data.start_Date) if pdc_hazard_data.start_Date else None,
                    create_ms=float(pdc_hazard_data.create_Date) if pdc_hazard_data.create_Date else None,
                )
                if self.observed_only and self.observation_status != PDC_OBSERVED:
                    log = logger.warning if self.observation_status == PDC_UNKNOWN else logger.info
                    log(
                        "PDC hazard %s is not an observed hazard (%s, rule: %s). No item is made.",
                        pdc_hazard_data.hazard_ID,
                        self.observation_status,
                        rule,
                    )
                    self.transform_summary.increment_skipped_rows()
                    self.transform_summary.mark_as_complete()
                    return
                if pdc_hazard_data.type_ID == PDC_EXTREME_TEMPERATURE and not classify_pdc_temperature(
                    pdc_hazard_data.hazard_Name, pdc_hazard_data.description
                ):
                    logger.warning(
                        "PDC hazard %s (%s) has words of both heat and cold, or of neither. No item is made.",
                        pdc_hazard_data.hazard_ID,
                        PDC_EXTREME_TEMPERATURE,
                    )
                    self.transform_summary.increment_skipped_rows()
                    self.transform_summary.mark_as_complete()
                    return
                exposure_details = self._get_valid_exposure_details()

                # NOTE: Event and hazard items are created once for all the exposure details (snapshots)
                if event_item := self.make_source_event_item(pdc_hazard_data, exposure_details):
                    hazard_item = self.make_hazard_item(event_item, pdc_hazard_data)
                    impact_items = [
                        impact_item
                        for exposure_detail in exposure_details
                        for impact_item in self.make_impact_items(event_item, exposure_detail)
                    ]

                    all_items = [event_item, hazard_item] + impact_items
                    self.set_item_hrefs(items=all_items, eoapi_url=self.data_source.eoapi_url)
                    self.add_related_links(event_item, hazard_items=[hazard_item], impact_items=impact_items)

                    yield event_item
                    yield hazard_item
                    yield from impact_items
                else:
                    self.transform_summary.increment_failed_rows()
            except Exception:
                self.transform_summary.increment_failed_rows()
                logger.warning("Failed to process PDC data", exc_info=True)
            self.transform_summary.mark_as_complete()
        else:
            logger.warning("No Hazard items found")

    @staticmethod
    def _is_in_scope(pdc_hazard_data: HazardEventValidator) -> bool:
        """Tell if the hazard is in the scope of the catalog.

        A BIOMEDICAL hazard is in scope only when its title is a disease outbreak (see
        `map_pdc_biomedical_title`). The skipped titles and the titles that get the general code
        are logged as warnings, so a new disease or a new naming by PDC is visible.
        """
        if pdc_hazard_data.type_ID != "BIOMEDICAL":
            return True
        codes, found = map_pdc_biomedical_title(pdc_hazard_data.hazard_Name)
        if codes is None:
            logger.warning(
                "PDC BIOMEDICAL hazard %s is not a disease outbreak (title: %r). No item is made.",
                pdc_hazard_data.hazard_ID,
                pdc_hazard_data.hazard_Name,
            )
            return False
        if found == "general":
            logger.warning(
                "PDC BIOMEDICAL hazard %s names no known disease (title: %r). The general code %s is used.",
                pdc_hazard_data.hazard_ID,
                pdc_hazard_data.hazard_Name,
                codes[0],
            )
        return True

    def _get_valid_exposure_details(self) -> List[ExposureDetailValidator]:
        """
        Validate the exposure details, earliest snapshot first.
        Invalid exposure details are skipped; the event and hazard items are still created.

        NOTE: Earliest first keeps monty:country_codes[0] (and so monty:corr_id) stable:
        a new snapshot can only append countries at the end.
        """
        exposure_details = []
        for exposure_detail_data in self.exposure_details:
            try:
                exposure_details.append(ExposureDetailValidator(**exposure_detail_data))
            except ValidationError:
                logger.warning("Invalid PDC exposure detail data, skipping impact items", exc_info=True)
        # NOTE: Sort by datetime (not the raw value) as the timestamp can be in milliseconds or seconds.
        # Sorting is stable, so snapshots with the same timestamp keep the input order.
        exposure_details = sorted(exposure_details, key=lambda e: self.get_exposure_datetime(e.timestamp))

        # NOTE: Snapshots with the same timestamp would create the same impact ids; keep the last one
        unique_exposure_details = {}
        for exposure_detail in exposure_details:
            timestamp_ms = self.get_exposure_timestamp_ms(exposure_detail.timestamp)
            if timestamp_ms in unique_exposure_details:
                logger.warning("Duplicate PDC exposure detail timestamp %s, keeping the last one", timestamp_ms)
            unique_exposure_details[timestamp_ms] = exposure_detail
        return list(unique_exposure_details.values())

    def make_source_event_item(
        self,
        pdc_hazard_data: HazardEventValidator,
        pdc_exposure_details: List[ExposureDetailValidator] | None = None,
    ):
        """
        Create an Event Item

        NOTE: Countries are collected from all the exposure details (earliest snapshot first)
        """
        pdc_exposure_details = pdc_exposure_details or []

        latitude = float(pdc_hazard_data.latitude)
        longitude = float(pdc_hazard_data.longitude)
        # Create the geojson point
        point = Point(longitude, latitude)
        geometry = mapping(point)
        bbox = [longitude, latitude, longitude, latitude]

        description = md(pdc_hazard_data.description).strip() or "NA"

        startdate = int(pdc_hazard_data.start_Date)
        enddate = int(pdc_hazard_data.end_Date)

        # NOTE: `fromtimestamp` without `tz` reads the epoch value in the local time zone of the machine.
        if startdate:
            startdate = datetime.fromtimestamp(startdate / 1_000, tz=pytz.utc)
        if enddate:
            enddate = datetime.fromtimestamp(enddate / 1_000, tz=pytz.utc)

        # NOTE: Exposure timestamp is intentionally not part of the event (and hazard) id,
        # so the same PDC hazard maps to the same item regardless of exposure availability.
        item_id = f"{STAC_EVENT_ID_PREFIX}{self.hazard_data['uuid']}-{self.hazard_data['hazard_ID']}"

        item = Item(
            id=item_id,
            geometry=geometry,
            bbox=bbox,
            datetime=startdate,
            properties={
                "title": pdc_hazard_data.hazard_Name,
                "description": description,
            },
        )
        # NOTE: Some PDC records end before they start; the end is only the expiry, so it is left out
        if (
            startdate
            and enddate
            and enddate >= startdate
            and (pdc_hazard_data.autoexpire or "").strip().upper() == PDC_AUTOEXPIRE_YES
        ):
            item.properties["expires"] = datetime_to_str(enddate)
            item.stac_extensions.append(TIMESTAMPS_EXTENSION)

        item.set_collection(self.get_event_collection())
        item.properties["roles"] = ["source", "event"]

        all_iso3 = []
        for pdc_exposure_data in pdc_exposure_details:
            all_iso3.extend([admin.country for admin in pdc_exposure_data.totalByCountry if admin.country])
        if not all_iso3:
            # NOTE: Without exposure data (or countries in it), get the country from the hazard location
            all_iso3.append(self.geocoder.get_iso3_from_point(point) or "UNK")

        MontyExtension.add_to(item)
        monty = MontyExtension.ext(item)
        monty.src_event_id = str(pdc_hazard_data.hazard_ID)
        monty.episode_number = self.episode_number
        # Source order, without duplicates: monty:corr_id uses country_codes[0].
        monty.country_codes = unique_in_order(all_iso3)

        hazard_codes = self._map_pdc_to_hazard_codes(
            hazard=pdc_hazard_data.type_ID,
            hazard_name=pdc_hazard_data.hazard_Name,
            description=pdc_hazard_data.description,
        )
        if not hazard_codes:
            # NOTE: The caller counts the hazard as a failed row.
            return None
        monty.hazard_codes = hazard_codes
        monty.hazard_codes = self.hazard_profiles.get_canonical_hazard_codes(item=item)

        # Generate keywords for discoverability
        # NOTE: The EM-DAT epidemic keys are only in the crosswalk rows of BI0101 (Airborne Diseases),
        # BI0105 and BI0230, so they would add the label of one of these to any disease (eg: Airborne
        # Diseases to Cholera). The keywords of a BIOMEDICAL hazard come from its UNDRR-ISC 2025 code.
        keyword_codes = monty.hazard_codes
        if pdc_hazard_data.type_ID == "BIOMEDICAL":
            keyword_codes = [self.hazard_profiles.get_undrr_2025_code(hazard_codes=monty.hazard_codes)]
        hazard_keywords = self.hazard_profiles.get_keywords(keyword_codes)
        country_keywords = [obj.admin0 for pdc_exposure_data in pdc_exposure_details for obj in pdc_exposure_data.totalByCountry]
        item.properties["keywords"] = unique_in_order(hazard_keywords + country_keywords)

        # TODO: Deal with correlation id if country_codes is a empty list
        if monty.country_codes:
            monty.compute_and_set_correlation_id(hazard_profiles=self.hazard_profiles)

        if self.geojson_path:
            item.add_asset("Maps", Asset(href=self.geojson_path, media_type="geojson", title="Polygon"))

        if pdc_hazard_data.snc_url:
            item.add_asset("report", Asset(href=pdc_hazard_data.snc_url, media_type="html", title="Report"))
        return item

    def _map_pdc_to_hazard_codes(
        self,
        hazard: str,
        hazard_name: Optional[str] = None,
        description: Optional[str] = None,
    ) -> List[str] | None:
        """
        Map PDC hazard types to standard classification codes.
        Returns codes in order: [UNDRR-ISC 2025, EM-DAT, GLIDE]

        A type in PDC_TYPES_WITHOUT_UNDRR_2025_CODE gives None, and no item is made for it.
        The codes of a BIOMEDICAL hazard come from its *hazard_name* (see `map_pdc_biomedical_title`):
        a title that is not a disease outbreak gives None.

        EXTREMETEMPERATURE is heat or cold: `classify_pdc_temperature` reads *hazard_name*, then
        *description*, to choose MH0501 (heatwave) or MH0502 (cold wave). It gives
        None when the words do not tell.

        The UNDRR-ISC 2025 code is the reference classification for the Monty extension.
        All three codes are included for maximum interoperability.

        Args:
            hazard: PDC hazard type (e.g., 'EARTHQUAKE', 'FLOOD')
            hazard_name: PDC hazard name (`hazard_Name`), used for BIOMEDICAL and EXTREMETEMPERATURE
            description: PDC hazard description, used for EXTREMETEMPERATURE only

        Returns:
            List of classification codes or None if not found
        """
        # Natural Hazards
        natural_hazards = {
            "AVALANCHE": ["MH0801", "nat-hyd-mmw-ava", "AV"],
            "DROUGHT": ["MH0401", "nat-cli-dro-dro", "DR"],
            "EARTHQUAKE": ["GH0101", "nat-geo-ear-gro", "EQ"],
            "FLOOD": ["MH0600", "nat-hyd-flo-flo", "FL"],
            "LANDSLIDE": ["GH0300", "nat-geo-mmd-lan", "LS"],
            # NOTE: PDC uses this type as a catch-all (rain, fog, freezing rain, general warnings).
            # The codes are the crosswalk row for severe weather; MH0103 is the nearest code.
            "SEVEREWEATHER": ["MH0103", "nat-met-sto-sev", "ST"],
            "STORM": ["MH0103", "nat-met-sto-sto", "ST"],
            "TORNADO": ["MH0305", "nat-met-sto-tor", "TO"],
            "CYCLONE": ["MH0306", "nat-met-sto-tro", "TC"],
            "TSUNAMI": ["MH0705", "nat-geo-ear-tsu", "TS"],
            "VOLCANO": ["GH0201", "nat-geo-vol-vol", "VO"],
            "WILDFIRE": ["EN0205", "nat-cli-wil-wil", "WF"],
            "WINTERSTORM": ["MH0403", "nat-met-sto-bli", "OT"],
            "HIGHWIND": ["MH0301", "nat-met-sto-sto", "VW"],
        }

        # Geopolitical & Technological Hazards
        # The triplet is one row of the crosswalk. These rows have no EM-DAT key.
        tech_social_hazards = {
            "ACTIVESHOOTER": ["SO0301", "OT"],  # Violence
            "CIVILUNREST": ["SO0103", "CE"],  # Civil Unrest
            "POLITICALCONFLICT": ["SO0103", "CE"],  # Civil Unrest (nearest code)
            "TERRORISM": ["SO0301", "OT"],  # Violence
        }

        # Combine all mappings
        hazard_mapping = {**natural_hazards, **tech_social_hazards}

        if hazard == PDC_EXTREME_TEMPERATURE:
            temperature = classify_pdc_temperature(hazard_name, description)
            if temperature is None:
                logger.warning(f"PDC hazard type '{hazard}' is not clearly heat or cold. No item is made.")
                return None
            return PDC_EXTREME_TEMPERATURE_CODES[temperature]

        if hazard in PDC_TYPES_WITHOUT_UNDRR_2025_CODE:
            logger.warning(f"PDC hazard type '{hazard}' has no UNDRR-ISC 2025 code. No item is made.")
            return None

        if hazard == "BIOMEDICAL":
            return map_pdc_biomedical_title(hazard_name)[0]

        if hazard not in hazard_mapping:
            logger.warning(f"PDC hazard type '{hazard}' not found in UNDRR-ISC 2025 mapping.")
            return None

        return hazard_mapping[hazard]

    def make_hazard_item(self, event_item: Item, hazard_data: HazardEventValidator) -> Item:
        """Create Hazard Item"""
        if not event_item:
            return None

        hazard_item = event_item.clone()
        hazard_item.id = event_item.id.replace(STAC_EVENT_ID_PREFIX, STAC_HAZARD_ID_PREFIX)
        hazard_item.properties["roles"] = ["source", "hazard"]
        hazard_item.set_collection(self.get_hazard_collection())

        monty = MontyExtension.ext(hazard_item)
        monty.hazard_codes = [self.hazard_profiles.get_undrr_2025_code(hazard_codes=monty.hazard_codes)]
        # Hazard Detail
        severity_rank = PDC_ALERT_LEVEL_RANKS.get((hazard_data.severity_ID or "").strip().upper())
        if severity_rank is None:
            logger.warning(
                "PDC hazard %s has the alert level %s, which is not one of %s. The severity value is %s.",
                hazard_data.hazard_ID,
                hazard_data.severity_ID,
                list(PDC_ALERT_LEVEL_RANKS),
                PDC_ALERT_LEVEL_NOT_RANKED,
            )
            severity_rank = PDC_ALERT_LEVEL_NOT_RANKED
        monty.hazard_detail = HazardDetail(
            severity_value=severity_rank,
            severity_unit=PDC_ALERT_LEVEL_UNIT,
            severity_label=hazard_data.severity_ID,
            estimate_type=MontyEstimateType.PRIMARY,
        )

        return hazard_item

    def get_nested_data(self, data: List[AdminData], keys) -> Optional[Any]:
        for key in keys:
            if isinstance(data, list):
                data = [item.__getattribute__(key) for item in data]
            elif hasattr(data, key):
                data = data.__getattribute__(key)
            else:
                return None
        return data

    def make_impact_items(self, event_item: Item, exposure_detail: ExposureDetailValidator | None) -> List[Item]:
        """Create Impact Items"""
        # NOTE: PDC gives the exposure of a hazard area, from a model: the people and the capital that
        # are in the area. These are not observed impacts. So the type is `potentially_affected` and
        # the estimate type is `modelled`, as for the GDACS exposure figures.
        impact_fields = {
            ("population", "total0_4", "value"): (MontyImpactExposureCategory.CHILDREN_0_4, MontyImpactType.POTENTIALLY_AFFECTED),
            ("population", "total5_9", "value"): (MontyImpactExposureCategory.CHILDREN_5_9, MontyImpactType.POTENTIALLY_AFFECTED),
            ("population", "total10_14", "value"): (
                MontyImpactExposureCategory.CHILDREN_10_14,
                MontyImpactType.POTENTIALLY_AFFECTED,
            ),
            ("population", "total15_19", "value"): (
                MontyImpactExposureCategory.CHILDREN_15_19,
                MontyImpactType.POTENTIALLY_AFFECTED,
            ),
            ("population", "total20_24", "value"): (
                MontyImpactExposureCategory.ADULT_20_24,
                MontyImpactType.POTENTIALLY_AFFECTED,
            ),
            ("population", "total25_29", "value"): (
                MontyImpactExposureCategory.ADULT_25_29,
                MontyImpactType.POTENTIALLY_AFFECTED,
            ),
            ("population", "total30_34", "value"): (
                MontyImpactExposureCategory.ADULT_30_34,
                MontyImpactType.POTENTIALLY_AFFECTED,
            ),
            ("population", "total35_39", "value"): (
                MontyImpactExposureCategory.ADULT_35_39,
                MontyImpactType.POTENTIALLY_AFFECTED,
            ),
            ("population", "total40_44", "value"): (
                MontyImpactExposureCategory.ADULT_40_44,
                MontyImpactType.POTENTIALLY_AFFECTED,
            ),
            ("population", "total45_49", "value"): (
                MontyImpactExposureCategory.ADULT_45_49,
                MontyImpactType.POTENTIALLY_AFFECTED,
            ),
            ("population", "total50_54", "value"): (
                MontyImpactExposureCategory.ADULT_50_54,
                MontyImpactType.POTENTIALLY_AFFECTED,
            ),
            ("population", "total55_59", "value"): (
                MontyImpactExposureCategory.ADULT_55_59,
                MontyImpactType.POTENTIALLY_AFFECTED,
            ),
            ("population", "total60_64", "value"): (
                MontyImpactExposureCategory.ADULT_60_64,
                MontyImpactType.POTENTIALLY_AFFECTED,
            ),
            ("population", "total65_Plus", "value"): (MontyImpactExposureCategory.ELDERLY, MontyImpactType.POTENTIALLY_AFFECTED),
            ("population", "total", "value"): (MontyImpactExposureCategory.ALL_PEOPLE, MontyImpactType.POTENTIALLY_AFFECTED),
            ("population", "households", "value"): (MontyImpactExposureCategory.HOUSEHOLDS, MontyImpactType.POTENTIALLY_AFFECTED),
            ("capital", "total", "value"): (MontyImpactExposureCategory.GLOBAL_CURRENCY, MontyImpactType.LOSS_COST),
            ("capital", "school", "value"): (MontyImpactExposureCategory.SCHOOLS, MontyImpactType.POTENTIALLY_AFFECTED),
            ("capital", "hospital", "value"): (MontyImpactExposureCategory.HOSPITALS, MontyImpactType.POTENTIALLY_AFFECTED),
        }
        if not event_item:
            return None

        impact_items = []
        if not exposure_detail:
            return impact_items
        impact_id_prefix = (
            f"{event_item.id.replace(STAC_EVENT_ID_PREFIX, STAC_IMPACT_ID_PREFIX)}"
            f"-{self.get_exposure_timestamp_ms(exposure_detail.timestamp)}-{self.episode_number}"
        )
        impact_datetime = self.get_exposure_datetime(exposure_detail.timestamp)
        admin_id_parts = self.get_admin_id_parts(exposure_detail.totalByAdmin)
        for field_key, field_values in impact_fields.items():
            for admin_item, admin_id_part in zip(exposure_detail.totalByAdmin, admin_id_parts):
                value = self.get_nested_data(admin_item, field_key)
                if value is None:
                    # NOTE: Skip only this impact item when the value is not available
                    continue
                impact_item = event_item.clone()
                impact_item.id = f"{impact_id_prefix}-{'-'.join(field_key[:-1])}-{admin_id_part}"
                impact_item.set_collection(self.get_impact_collection())
                impact_item.properties["roles"] = ["source", "impact"]
                # NOTE: Impact is a snapshot of the exposure; start/end datetime are kept from the event
                impact_item.datetime = impact_datetime
                monty = MontyExtension.ext(impact_item)
                monty.country_codes = [admin_item.country]  # type: ignore
                # Impact Detail
                category, impact_type = field_values
                monty.impact_detail = self.get_impact_detail(category, impact_type, value)
                # Title: the event title, the impact field and the place of the row
                field_label = PDC_IMPACT_FIELD_LABELS[field_key[:-1]]
                place = ", ".join(part for part in (admin_item.admin2, admin_item.admin1, admin_item.country) if part)
                impact_item.properties["title"] = f"{event_item.properties['title']} - {field_label} ({place})"
                # Keywords: those of the event, then the labels of the impact type and of the exposure category
                impact_item.properties["keywords"] = unique_in_order(
                    event_item.properties.get("keywords", [])
                    + [IMPACT_TYPE_LABELS[impact_type], IMPACT_CATEGORY_LABELS[category]]
                )
                impact_items.append(impact_item)
        return impact_items

    @staticmethod
    def get_exposure_timestamp_ms(timestamp: float) -> int:
        """Exposure snapshot timestamp (milliseconds or seconds since epoch) to milliseconds since epoch"""
        # NOTE: PDC sends milliseconds; values below 1e11 (year 5138 in seconds) are treated as seconds
        timestamp = float(timestamp)
        milliseconds = timestamp if timestamp >= 1e11 else timestamp * 1_000
        return int(round(milliseconds))

    @classmethod
    def get_exposure_datetime(cls, timestamp: float) -> datetime:
        """Exposure snapshot timestamp (milliseconds or seconds since epoch) to UTC datetime"""
        return datetime.fromtimestamp(cls.get_exposure_timestamp_ms(timestamp) / 1_000, tz=pytz.utc)

    @staticmethod
    def get_admin_id_part(admin_item: AdminData) -> str:
        """Id part of an admin row: country, and admin1/admin2 when available (unique per totalByAdmin row)"""
        parts = [admin_item.country]
        for admin in (admin_item.admin1, admin_item.admin2):
            if admin and (admin_part := PDCTransformer.get_ascii_id_part(admin)):
                parts.append(admin_part)
        return "-".join(parts)

    @staticmethod
    def get_ascii_id_part(name: str) -> str:
        """Lowercase ASCII id part of a name (eg: "San Martín" -> "san-martin"); empty if nothing is left"""
        ascii_name = unicodedata.normalize("NFKD", name).encode("ascii", "ignore").decode("ascii")
        return re.sub(r"[^a-z0-9_.]+", "-", ascii_name.lower()).strip("-")

    @classmethod
    def get_admin_id_parts(cls, admin_items: List[AdminData]) -> List[str]:
        """
        Id part of each totalByAdmin row.

        The last part is 0 for a row without collision, and the row index for a row with the same
        country/admin1/admin2 as a previous row (eg: same country without admin1/admin2).
        """
        id_parts: List[str] = []
        seen = set()
        for index, admin_item in enumerate(admin_items):
            id_part = cls.get_admin_id_part(admin_item)
            if id_part in seen:
                logger.warning(
                    "PDC totalByAdmin rows with the same country/admin1/admin2 (%s); using row index %s in the impact id",
                    id_part,
                    index,
                )
                id_parts.append(f"{id_part}-{index}")
            else:
                seen.add(id_part)
                id_parts.append(f"{id_part}-0")
        return id_parts

    def get_impact_detail(self, category: MontyImpactExposureCategory, impact_type: MontyImpactType, value: float):
        """Create an Impact detail object

        The people and asset figures are counts. The capital figure is an amount of money, and the PDC payload
        does not give its currency, so it has no unit.
        """
        unit = None if impact_type == MontyImpactType.LOSS_COST else "count"
        return ImpactDetail(category=category, type=impact_type, value=value, unit=unit, estimate_type=MontyEstimateType.MODELLED)
