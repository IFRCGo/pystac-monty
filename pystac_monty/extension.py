"""Implements the :stac-ext:`Monty Extension <monty>`."""

from __future__ import annotations

from abc import ABC
from collections.abc import Mapping
from typing import Any, Generic, Iterator, Literal, TypeVar, Union, cast

import pystac
import pystac.extensions
import pystac.extensions.ext
from pystac.extensions import item_assets
from pystac.extensions.base import ExtensionManagementMixin, PropertiesExtension
from pystac.extensions.hooks import ExtensionHooks
from pystac.utils import StringEnum, get_opt, get_required, map_opt

from pystac_monty.hazard_profiles import HazardProfiles, MontyHazardProfiles
from pystac_monty.paring import Pairing

__version__ = "0.4.0"  # x-release-please-version

T = TypeVar("T", pystac.Collection, pystac.Item, pystac.Asset, item_assets.AssetDefinition)

SCHEMA_URI = "https://ifrcgo.org/monty-stac-extension/v1.3.0/schema.json"

PREFIX: str = "monty:"

# Item properties
ITEM_COUNTRY_CODES_PROP = PREFIX + "country_codes"
ITEM_CORR_ID_PROP = PREFIX + "corr_id"
ITEM_HAZARD_CODES_PROP = PREFIX + "hazard_codes"
ITEM_HAZARD_DETAIL_PROP = PREFIX + "hazard_detail"
ITEM_IMPACT_DETAIL_PROP = PREFIX + "impact_detail"
ITEM_EPISODE_NUMBER_PROP = PREFIX + "episode_number"
ITEM_SOURCE_EVENT_ID_PROP = PREFIX + "src_event_id"
ITEM_RESPONSE_DETAIL_PROP = PREFIX + "response_detail"

# Hazard Detail properties
HAZDET_CLUSTER_PROP = "cluster"
HAZDET_SEV_VALUE_PROP = "severity_value"
HAZDET_SEV_UNIT_PROP = "severity_unit"
HAZDET_SEV_LABEL_PROP = "severity_label"
HAZDET_ESTIMATE_TYPE_PROP = "estimate_type"

# Impact Detail properties
IMPDET_CATEGORY_PROP = "category"
IMPDET_TYPE_PROP = "type"
IMPDET_VALUE_PROP = "value"
IMPDET_UNIT_PROP = "unit"
IMPDET_ESTIMATE_TYPE_PROP = "estimate_type"
IMPDET_DESCRIPTION_PROP = "description"

# Response Detail properties
RESPDET_TYPE_PROP = "type"
RESPDET_SOURCE_ID_PROP = "source_id"
RESPDET_STATUS_PROP = "status"
RESPDET_MONITORING_NUMBER_PROP = "monitoring_number"
RESPDET_PRODUCER_PROP = "producer"
RESPDET_METHODOLOGY_PROP = "methodology"
RESPDET_SENDAI_TARGETS_PROP = "sendai_targets"
RESPDET_SECTORS_PROP = "sectors"

# Link attributes
LINK_ATTRS_OCCURRENCE_TYPE_PROP = "occ_type"
LINK_ATTRS_OCCURRENCE_PROBABILITY_PROP = "occ_prob"
LINK_ATTRS_OCCURRENCE_PROBABILITY_DEF_PROP = "occ_probdef"


class MontyRoles(StringEnum):
    """A set of roles are defined to describe the type of the data."""

    EVENT = "event"
    REFERENCE = "reference"
    SOURCE = "source"
    HAZARD = "hazard"
    IMPACT = "impact"
    RESPONSE = "response"


class MontyOccurenceTypeLinkAttributes(StringEnum):
    """Allowed values for ``axis`` field of :class:`HorizontalSpatialDimension`
    object."""

    KNOWN = "known"
    POTENTIAL = "potential"


class MontyEstimateType(StringEnum):
    """Allowed values for ``estimate_type`` field of :class:`HazardDetail`
    object."""

    PRIMARY = "primary"
    SECONDARY = "secondary"
    MODELLED = "modelled"


class MontyResponseType(StringEnum):
    """Allowed values for ``type`` field of :class:`ResponseDetail` object.

    Format is ``{domain}-{type}`` with ``domain`` in ``eo``, ``hum``, ``fin``. See the
    `response taxonomy <https://github.com/IFRCGo/monty-stac-extension/blob/main/docs/model/response-taxonomy.md>`_
    for the full vocabulary.
    """

    EO_DATA = "eo-dat"
    EO_REFERENCE = "eo-ref"
    EO_FIRST_ESTIMATE = "eo-fep"
    EO_DELINEATION = "eo-del"
    EO_GRADING = "eo-gra"
    EO_POPULATION_EXPOSURE = "eo-pop"
    EO_MONITORING = "eo-mon"
    EO_SITUATIONAL_REPORT = "eo-sr"
    EO_VALUE_ADDED_PRODUCT = "eo-vap"
    HUM_SHELTER = "hum-shelter"
    HUM_HEALTH = "hum-health"
    HUM_WASH = "hum-wash"
    HUM_FOOD = "hum-food"
    HUM_NUTRITION = "hum-nutrition"
    HUM_PROTECTION = "hum-protection"
    HUM_EDUCATION = "hum-education"
    HUM_CCCM = "hum-cccm"
    HUM_EARLY_RECOVERY = "hum-early-recovery"
    HUM_LOGISTICS = "hum-logistics"
    HUM_TELECOM = "hum-telecom"
    HUM_DRR = "hum-drr"
    FIN_DREF = "fin-dref"
    FIN_EMERGENCY_APPEAL = "fin-ea"
    FIN_ANTICIPATORY_ACTION = "fin-aa"
    FIN_PDNA = "fin-pdna"


class MontyResponseStatus(StringEnum):
    """Allowed values for ``status`` field of :class:`ResponseDetail` object."""

    PLANNED = "planned"
    IN_PRODUCTION = "in-production"
    PUBLISHED = "published"
    FINISHED = "finished"
    NO_IMPACT = "no-impact"
    WITHDRAWN = "withdrawn"


class MontyMethodology(StringEnum):
    """Allowed values for ``methodology`` field of :class:`ResponseDetail` object."""

    HUMAN_INTERPRETED = "human_interpreted"
    SEMI_AUTOMATED = "semi_automated"
    AUTOMATED = "automated"
    MODELLED = "modelled"


class MontyImpactExposureCategory(StringEnum):
    ALL_PEOPLE = "people"
    CROPS = "crops"
    WOMEN = "women"
    MEN = "men"
    CHILDREN_0_4 = "children_0_4"
    CHILDREN_5_9 = "children_5_9"
    CHILDREN_10_14 = "children_10_14"
    CHILDREN_15_19 = "children_15_19"
    ADULT_20_24 = "adult_20_24"
    ADULT_25_29 = "adult_25_29"
    ADULT_30_34 = "adult_30_34"
    ADULT_35_39 = "adult_35_39"
    ADULT_40_44 = "adult_40_44"
    ADULT_45_49 = "adult_45_49"
    ADULT_50_54 = "adult_50_54"
    ADULT_55_59 = "adult_55_59"
    ADULT_60_64 = "adult_60_64"
    ELDERLY = "elderly"
    CHILDREN_UNDER_14 = "children_under14"
    CHILDREN_UNDER_18 = "children_under18"
    WHEELCHAIR_USERS = "wheelchair_users"
    ROADS = "roads"
    RAIL_WAYS = "railways"
    VULNERABLE_EMPLOYMENT = "vulnerable_employment"
    BUILDINGS = "buildings"
    RECONSTRUCTION_COSTS = "reconstruction_costs"
    HOSPITALS = "hospitals"
    SCHOOLS = "schools"
    LOCAL_CURRENCY = "local_currency"
    GLOBAL_CURRENCY = "global_currency"
    INFLATION_ADJUSTED_LOCAL_CURRENCY = "local_currency_adj"
    INFLATION_ADJUSTED_GLOBAL_CURRENCY = "global_currency_adj"
    USD_UNSURE = "usd_uncertain"
    CATTLE = "cattle"
    AID_GENERAL = "aid_general"
    ALERTSCORE = "alertscore"
    IFRC_APPEAL_CONTRIBUTION = "ifrc_contribution"
    IFRC_APPEAL_REQUESTED = "ifrc_request"
    TOTAL_AFFECTED = "total_affected"
    HOUSEHOLDS = "households"


class MontyImpactExposureCatgoryLabel(Mapping[MontyImpactExposureCategory, str]):
    def __init__(self) -> None:
        self._data = {
            MontyImpactExposureCategory.ALL_PEOPLE: "People (All Demographics)",
            MontyImpactExposureCategory.CROPS: "Crops",
            MontyImpactExposureCategory.WOMEN: "Women",
            MontyImpactExposureCategory.MEN: "Men",
            MontyImpactExposureCategory.CHILDREN_0_4: "Children (0-4)",
            MontyImpactExposureCategory.CHILDREN_5_9: "Children (5-9)",
            MontyImpactExposureCategory.CHILDREN_10_14: "Children (10-14)",
            MontyImpactExposureCategory.CHILDREN_15_19: "Children (15-19)",
            MontyImpactExposureCategory.ADULT_20_24: "Adult (20-24)",
            MontyImpactExposureCategory.ADULT_25_29: "Adult (25-29)",
            MontyImpactExposureCategory.ADULT_30_34: "Adult (30-34)",
            MontyImpactExposureCategory.ADULT_35_39: "Adult (35-39)",
            MontyImpactExposureCategory.ADULT_40_44: "Adult (40-44)",
            MontyImpactExposureCategory.ADULT_45_49: "Adult (45-49)",
            MontyImpactExposureCategory.ADULT_50_54: "Adult (50-54)",
            MontyImpactExposureCategory.ADULT_55_59: "Adult (55-59)",
            MontyImpactExposureCategory.ADULT_60_64: "Adult (60-64)",
            MontyImpactExposureCategory.ELDERLY: "Elderly (Over 65)",
            MontyImpactExposureCategory.WHEELCHAIR_USERS: "Wheelchair Users",
            MontyImpactExposureCategory.ROADS: "Road",
            MontyImpactExposureCategory.RAIL_WAYS: "Rail ways",
            MontyImpactExposureCategory.VULNERABLE_EMPLOYMENT: "Population in Vulnerable Employment",
            MontyImpactExposureCategory.BUILDINGS: "Buildings",
            MontyImpactExposureCategory.RECONSTRUCTION_COSTS: "Reconstruction Costs",
            MontyImpactExposureCategory.HOSPITALS: "Hospitals",
            MontyImpactExposureCategory.SCHOOLS: "Schools",
            MontyImpactExposureCategory.LOCAL_CURRENCY: "Local Currency [Date of Event]",
            MontyImpactExposureCategory.GLOBAL_CURRENCY: "Global/Regional Currency (e.g. USD)",
            MontyImpactExposureCategory.INFLATION_ADJUSTED_LOCAL_CURRENCY: "Inflation-Adjusted Local Currency [Date of Event]",
            MontyImpactExposureCategory.INFLATION_ADJUSTED_GLOBAL_CURRENCY: "Inflation-Adjusted Global/Regional Currency (USD)",
            MontyImpactExposureCategory.USD_UNSURE: "USD [Unsure]",
            MontyImpactExposureCategory.CATTLE: "Cattle",
            MontyImpactExposureCategory.AID_GENERAL: "Aid (General)",
            MontyImpactExposureCategory.ALERTSCORE: "Alertscore",
            MontyImpactExposureCategory.IFRC_APPEAL_CONTRIBUTION: "IFRC Appeal Contribution",
            MontyImpactExposureCategory.IFRC_APPEAL_REQUESTED: "IFRC Appeal Requested",
            MontyImpactExposureCategory.TOTAL_AFFECTED: "Total Affected (unspecified)",
            MontyImpactExposureCategory.HOUSEHOLDS: "Households",
        }

    def __getitem__(self, key: MontyImpactExposureCategory) -> str:
        return self._data[key]

    def __len__(self) -> int:
        return len(self._data)

    def __iter__(self) -> Iterator[MontyImpactExposureCategory]:
        return iter(self._data)


class MontyImpactType(StringEnum):
    UNSPECIFIED = "unspecified"
    UNAFFECTED = "unaffected"
    DAMAGED = "damaged"
    DESTROYED = "destroyed"
    POTENTIALLY_DAMAGED = "potentially_damaged"
    TOTAL_AFFECTED = "affected_total"
    DIRECTLY_AFFECTED = "affected_direct"
    INDIRECTLY_AFFECTED = "affected_indirect"
    POTENTIALLY_AFFECTED = "potentially_affected"
    DEATH = "death"
    MISSING = "missing"
    INJURED = "injured"
    EVACUATED = "evacuated"
    RELOCATED = "relocated"
    ASSISTED = "assisted"
    EMERGENCY_SHELTERED = "shelter_emergency"
    TEMPORARY_ACCOMMODATED = "shelter_temporary"
    LONG_TERM_ACCOMMODATED = "shelter_longterm"
    IN_NEED = "in_need"
    TARGETED = "targeted"
    DISRUPTED = "disrupted"
    LOSS_COST = "cost"
    HOMELESS = "homeless"
    INTERNALLY_DISPLACED_PERSONS = "displaced_internal"
    EXTERNALLY_DISPLACED_PERSONS = "displaced_external"
    TOTAL_DISPLACED_PERSONS = "displaced_total"
    ALERTSCORE = "alertscore"
    HIGHEST_RISK = "highest_risk"


class MontyImpactTypeLabel(Mapping[MontyImpactType, str]):
    def __init__(self) -> None:
        self._data = {
            MontyImpactType.UNSPECIFIED: "Unspecified",
            MontyImpactType.UNAFFECTED: "Unaffected",
            MontyImpactType.DAMAGED: "Damaged",
            MontyImpactType.DESTROYED: "Destroyed",
            MontyImpactType.POTENTIALLY_DAMAGED: "Potentially Damaged",
            MontyImpactType.TOTAL_AFFECTED: "Total Affected",
            MontyImpactType.DIRECTLY_AFFECTED: "Directly Affected",
            MontyImpactType.INDIRECTLY_AFFECTED: "Indirectly Affected",
            MontyImpactType.DEATH: "Death",
            MontyImpactType.MISSING: "Missing",
            MontyImpactType.INJURED: "Injured",
            MontyImpactType.EVACUATED: "Evacuated",
            MontyImpactType.RELOCATED: "Relocated",
            MontyImpactType.ASSISTED: "Assisted (Recieved Aid/Support)",
            MontyImpactType.EMERGENCY_SHELTERED: "Emergency Sheltered",
            MontyImpactType.TEMPORARY_ACCOMMODATED: "Temporary Accommodated",
            MontyImpactType.LONG_TERM_ACCOMMODATED: "Long-Term Accommodated",
            MontyImpactType.IN_NEED: "In Need",
            MontyImpactType.TARGETED: "Targeted",
            MontyImpactType.DISRUPTED: "Disrupted",
            MontyImpactType.LOSS_COST: "Loss (Cost)",
            MontyImpactType.HOMELESS: "Homeless",
            MontyImpactType.INTERNALLY_DISPLACED_PERSONS: "Internally Displaced Persons (IDPs)",
            MontyImpactType.EXTERNALLY_DISPLACED_PERSONS: "Refugees, Asylum Seekers and Externally Displaced Persons",  # noqa: E501
            MontyImpactType.TOTAL_DISPLACED_PERSONS: "Displaced Persons (Internal & External)",
            MontyImpactType.ALERTSCORE: "Alertscore",
            MontyImpactType.POTENTIALLY_AFFECTED: "Potentially Affected",
            MontyImpactType.HIGHEST_RISK: "Highest Risk",
        }

    def __getitem__(self, key: MontyImpactType) -> str:
        return self._data[key]

    def __len__(self) -> int:
        return len(self._data)

    def __iter__(self) -> Iterator[MontyImpactType]:
        return iter(self._data)


class HazardDetail(ABC):
    """Object that contains the details of the hazard.
    Preferably used only in a Hazard item. See the :stac-ext:`Monty Hazard Detail Object
    <monty#montyhazard_detail>` docs for details.

    `severity_value` and `severity_unit` are always written, because the schema requires
    them. The two are null together when the source gives no severity. Do not give a
    placeholder such as -1.
    """

    properties: dict[str, Any]

    def __init__(
        self,
        severity_value: float | None = None,
        severity_unit: str | None = None,
        severity_label: str | None = None,
        estimate_type: MontyEstimateType | None = None,
        **kwargs: Any,
    ) -> None:
        self.properties = {}

        self.severity_value = severity_value
        # A unit with no value has no meaning, and the schema rejects it
        self.severity_unit = severity_unit if severity_value is not None else None
        if severity_label:
            self.severity_label = severity_label
        if estimate_type:
            self.estimate_type = estimate_type

        # Add any additional properties
        for key, value in kwargs.items():
            self.properties[key] = value

    @property
    def severity_value(self) -> float | None:
        """The maximum value of the hazard. None when the source gives no severity."""
        return self.properties.get(HAZDET_SEV_VALUE_PROP)

    @severity_value.setter
    def severity_value(self, v: float | None) -> None:
        self.properties[HAZDET_SEV_VALUE_PROP] = v

    @property
    def severity_unit(self) -> str | None:
        """The unit of the maximum value of the hazard. None when `severity_value` is None."""
        return self.properties.get(HAZDET_SEV_UNIT_PROP)

    @severity_unit.setter
    def severity_unit(self, v: str | None) -> None:
        self.properties[HAZDET_SEV_UNIT_PROP] = v

    @property
    def severity_label(self) -> str:
        """The label of the severity."""
        return get_opt(self.properties.get(HAZDET_SEV_LABEL_PROP))

    @severity_label.setter
    def severity_label(self, v: str) -> None:
        self.properties[HAZDET_SEV_LABEL_PROP] = v

    @property
    def estimate_type(self) -> MontyEstimateType:
        """The type of the estimate."""
        return get_opt(self.properties.get(HAZDET_ESTIMATE_TYPE_PROP))

    @estimate_type.setter
    def estimate_type(self, v: MontyEstimateType) -> None:
        self.properties[HAZDET_ESTIMATE_TYPE_PROP] = v

    def to_dict(self) -> dict[str, Any]:
        return self.properties

    @staticmethod
    def from_dict(d: dict[str, Any]) -> HazardDetail:
        # Extract standard properties
        severity_value = d.get(HAZDET_SEV_VALUE_PROP)
        severity_unit = d.get(HAZDET_SEV_UNIT_PROP)
        severity_label = d.get(HAZDET_SEV_LABEL_PROP)
        estimate_type = d.get(HAZDET_ESTIMATE_TYPE_PROP)

        # Create the HazardDetail with standard properties
        hazard_detail = HazardDetail(
            severity_value=severity_value,
            severity_unit=severity_unit,
            severity_label=severity_label,
            estimate_type=estimate_type,
        )

        # Add any additional properties
        for key, value in d.items():
            if key not in [
                HAZDET_SEV_VALUE_PROP,
                HAZDET_SEV_UNIT_PROP,
                HAZDET_SEV_LABEL_PROP,
                HAZDET_ESTIMATE_TYPE_PROP,
            ]:
                hazard_detail.properties[key] = value

        return hazard_detail


class ResponseDetail(ABC):
    """Object that contains the details of a response.
    Preferably used only in a Response item. See the :stac-ext:`Monty Response Detail Object
    <monty#montyresponse_detail>` docs for details.
    """

    properties: dict[str, Any]

    def __init__(
        self,
        type: str,
        source_id: str | None = None,
        status: MontyResponseStatus | None = None,
        monitoring_number: int | None = None,
        producer: str | None = None,
        methodology: MontyMethodology | None = None,
        sendai_targets: list[str] | None = None,
        sectors: list[str] | None = None,
    ) -> None:
        self.properties = {}
        self.type = type
        if source_id:
            self.source_id = source_id
        if status:
            self.status = status
        if monitoring_number is not None:
            self.monitoring_number = monitoring_number
        if producer:
            self.producer = producer
        if methodology:
            self.methodology = methodology
        if sendai_targets:
            self.sendai_targets = sendai_targets
        if sectors:
            self.sectors = sectors

    @property
    def type(self) -> str:
        """The response type code, e.g. ``eo-del`` or ``hum-shelter``."""
        return get_required(
            self.properties.get(RESPDET_TYPE_PROP),
            ITEM_RESPONSE_DETAIL_PROP,
            RESPDET_TYPE_PROP,
        )

    @type.setter
    def type(self, v: str) -> None:
        self.properties[RESPDET_TYPE_PROP] = v

    @property
    def source_id(self) -> str:
        """The native identifier of the response in its source system."""
        return get_opt(self.properties.get(RESPDET_SOURCE_ID_PROP))

    @source_id.setter
    def source_id(self, v: str) -> None:
        self.properties[RESPDET_SOURCE_ID_PROP] = v

    @property
    def status(self) -> MontyResponseStatus:
        """The lifecycle status of the response product."""
        return get_opt(self.properties.get(RESPDET_STATUS_PROP))

    @status.setter
    def status(self, v: MontyResponseStatus) -> None:
        self.properties[RESPDET_STATUS_PROP] = v

    @property
    def monitoring_number(self) -> int:
        """The iteration number for monitoring updates. Its presence marks the item
        as a monitoring update."""
        return get_opt(self.properties.get(RESPDET_MONITORING_NUMBER_PROP))

    @monitoring_number.setter
    def monitoring_number(self, v: int) -> None:
        self.properties[RESPDET_MONITORING_NUMBER_PROP] = v

    @property
    def producer(self) -> str:
        """The organisation that produced the response."""
        return get_opt(self.properties.get(RESPDET_PRODUCER_PROP))

    @producer.setter
    def producer(self, v: str) -> None:
        self.properties[RESPDET_PRODUCER_PROP] = v

    @property
    def methodology(self) -> MontyMethodology:
        """The type of analysis used to produce the response."""
        return get_opt(self.properties.get(RESPDET_METHODOLOGY_PROP))

    @methodology.setter
    def methodology(self, v: MontyMethodology) -> None:
        self.properties[RESPDET_METHODOLOGY_PROP] = v

    @property
    def sendai_targets(self) -> list[str]:
        """The Sendai Framework targets this response contributes to."""
        return get_opt(self.properties.get(RESPDET_SENDAI_TARGETS_PROP))

    @sendai_targets.setter
    def sendai_targets(self, v: list[str]) -> None:
        self.properties[RESPDET_SENDAI_TARGETS_PROP] = v

    @property
    def sectors(self) -> list[str]:
        """The IASC clusters / IFRC EPoA sectors covered, for humanitarian items."""
        return get_opt(self.properties.get(RESPDET_SECTORS_PROP))

    @sectors.setter
    def sectors(self, v: list[str]) -> None:
        self.properties[RESPDET_SECTORS_PROP] = v

    def is_monitoring_update(self) -> bool:
        """Indicates if this response is a monitoring update of a prior iteration."""
        return self.properties.get(RESPDET_MONITORING_NUMBER_PROP) is not None

    def sendai_targets_set(self) -> set[str]:
        """The Sendai Framework targets this response contributes to, as a set."""
        return set(self.properties.get(RESPDET_SENDAI_TARGETS_PROP) or [])

    def to_dict(self) -> dict[str, Any]:
        return self.properties

    @staticmethod
    def from_dict(d: dict[str, Any]) -> ResponseDetail:
        type_str: str = get_required(d.get(RESPDET_TYPE_PROP), ITEM_RESPONSE_DETAIL_PROP, RESPDET_TYPE_PROP)

        status_str = d.get(RESPDET_STATUS_PROP)
        status = MontyResponseStatus(status_str) if status_str else None

        methodology_str = d.get(RESPDET_METHODOLOGY_PROP)
        methodology = MontyMethodology(methodology_str) if methodology_str else None

        return ResponseDetail(
            type=type_str,
            source_id=d.get(RESPDET_SOURCE_ID_PROP),
            status=status,
            monitoring_number=d.get(RESPDET_MONITORING_NUMBER_PROP),
            producer=d.get(RESPDET_PRODUCER_PROP),
            methodology=methodology,
            sendai_targets=d.get(RESPDET_SENDAI_TARGETS_PROP),
            sectors=d.get(RESPDET_SECTORS_PROP),
        )


class ImpactDetail(ABC):
    """Object that contains the details of the impact.
    Preferably used only in a Impact item. See the :stac-ext:`Monty Impact Detail Object
    <monty#montyimpact_detail>` docs for details.
    """

    properties: dict[str, Any]

    def __init__(
        self,
        category: MontyImpactExposureCategory,
        type: MontyImpactType,
        value: float,
        unit: str | None = None,
        estimate_type: MontyEstimateType | None = None,
        description: str | None = None,
    ) -> None:
        self.properties = {}
        self.category = category
        self.type = type
        self.value = value
        if unit:
            self.unit = unit
        if estimate_type:
            self.estimate_type = estimate_type
        if description:
            self.description = description

    @property
    def category(self) -> str:
        """The cluster of the hazard."""
        return get_required(
            self.properties.get(IMPDET_CATEGORY_PROP),
            ITEM_IMPACT_DETAIL_PROP,
            IMPDET_CATEGORY_PROP,
        )

    @category.setter
    def category(self, v: str) -> None:
        self.properties[IMPDET_CATEGORY_PROP] = v

    @property
    def type(self) -> str:
        """The cluster of the impact."""
        return get_required(
            self.properties.get(IMPDET_TYPE_PROP),
            ITEM_IMPACT_DETAIL_PROP,
            IMPDET_TYPE_PROP,
        )

    @type.setter
    def type(self, v: str) -> None:
        self.properties[IMPDET_TYPE_PROP] = v

    @property
    def value(self) -> float:
        """The maximum value of the impact."""
        return get_required(
            self.properties.get(IMPDET_VALUE_PROP),
            ITEM_IMPACT_DETAIL_PROP,
            IMPDET_VALUE_PROP,
        )

    @value.setter
    def value(self, v: float) -> None:
        self.properties[IMPDET_VALUE_PROP] = v

    @property
    def unit(self) -> str:
        """The unit of the maximum value of the impact."""
        return get_opt(self.properties.get(IMPDET_UNIT_PROP))

    @unit.setter
    def unit(self, v: str) -> None:
        self.properties[IMPDET_UNIT_PROP] = v

    @property
    def estimate_type(self) -> MontyEstimateType:
        """The type of the estimate."""
        return get_opt(self.properties.get(IMPDET_ESTIMATE_TYPE_PROP))

    @estimate_type.setter
    def estimate_type(self, v: MontyEstimateType) -> None:
        self.properties[IMPDET_ESTIMATE_TYPE_PROP] = v

    @property
    def description(self) -> str | None:
        """A description of the impact figure."""
        return get_opt(self.properties.get(IMPDET_DESCRIPTION_PROP))

    @description.setter
    def description(self, v: str) -> None:
        self.properties[IMPDET_DESCRIPTION_PROP] = v

    def to_dict(self) -> dict[str, Any]:
        return self.properties

    @staticmethod
    def from_dict(d: dict[str, Any]) -> ImpactDetail:
        category_str: str = get_required(d.get(IMPDET_CATEGORY_PROP), "impact_detail", IMPDET_CATEGORY_PROP)
        type_str: str = get_required(d.get(IMPDET_TYPE_PROP), "impact_detail", IMPDET_TYPE_PROP)
        value: float = get_required(d.get(IMPDET_VALUE_PROP), "impact_detail", IMPDET_VALUE_PROP)

        # Convert strings to enum values
        category = MontyImpactExposureCategory(category_str)
        impact_type = MontyImpactType(type_str)

        # Get optional properties
        unit = d.get(IMPDET_UNIT_PROP)
        estimate_type_str = d.get(IMPDET_ESTIMATE_TYPE_PROP)
        estimate_type = MontyEstimateType(estimate_type_str) if estimate_type_str else None
        description = d.get(IMPDET_DESCRIPTION_PROP)

        return ImpactDetail(category, impact_type, value, unit, estimate_type, description)


class MontyExtension(
    Generic[T],
    PropertiesExtension,
    ExtensionManagementMixin[Union[pystac.Collection, pystac.Item]],
):
    """An abstract class that can be used to extend the properties of a
    :class:`~pystac.Collection`, :class:`~pystac.Item`, or :class:`~pystac.Asset` with
    properties from the :stac-ext:`Monty Extension <monty>`. This class is
    generic over the type of STAC Object to be extended (e.g. :class:`~pystac.Item`,
    :class:`~pystac.Asset`).

    To create a concrete instance of :class:`MontyExtension`, use the
    :meth:`MontyExtension.ext` method. For example:

    .. code-block:: python

       >>> item: pystac.Item = ...
       >>> dc_ext = MontyExtension.ext(item)
    """

    name: Literal["monty"] = "monty"
    pairing: Pairing = Pairing()

    def apply(
        self,
        correlation_id: str,
        country_codes: list[str],
        hazard_codes: list[str] | None = None,
    ) -> None:
        """Applies Monty Extension properties to the extended
        :class:`~pystac.Collection`, :class:`~pystac.Item`.

        Args:
            correlation_id : str
                The correlation ID.
            country_codes : list[str]
                The country codes.
            hazard_codes : list[str] | None
                The hazard codes.
        """
        self.correlation_id = correlation_id
        self.country_codes = country_codes
        self.hazard_codes = hazard_codes

    @property
    def correlation_id(self) -> str:
        """A unique correlation identifier for the event of the data."""
        result = get_required(self._get_property(ITEM_CORR_ID_PROP, str), self, ITEM_CORR_ID_PROP)
        return result

    @correlation_id.setter
    def correlation_id(self, v: str) -> None:
        self._set_property(ITEM_CORR_ID_PROP, v)

    def compute_and_set_correlation_id(self, hazard_profiles: HazardProfiles = MontyHazardProfiles()) -> None:
        # if the object is an ItemMontyExtension, we can generate the correlation id
        if hasattr(self, "item") and isinstance(self.item, pystac.Item):
            self.correlation_id = self.pairing.generate_correlation_id(self.item, hazard_profiles)
        else:
            raise ValueError("Correlation ID can only be computed for Items")

    @property
    def country_codes(self) -> list[str]:
        """A unique correlation identifier for the event of the data."""
        result = get_required(
            self._get_property(ITEM_COUNTRY_CODES_PROP, list[str]),
            self,
            ITEM_COUNTRY_CODES_PROP,
        )
        return result

    @country_codes.setter
    def country_codes(self, v: list[str]) -> None:
        self._set_property(ITEM_COUNTRY_CODES_PROP, v)

    @property
    def hazard_codes(self) -> list[str] | None:
        """A list of hazard codes."""
        result = self._get_property(ITEM_HAZARD_CODES_PROP, list[str])

        return result

    @hazard_codes.setter
    def hazard_codes(self, v: list[str] | None) -> None:
        self._set_property(ITEM_HAZARD_CODES_PROP, v)

    @property
    def hazard_detail(self) -> HazardDetail | None:
        """The details of the hazard."""
        result = map_opt(HazardDetail.from_dict, self._get_property(ITEM_HAZARD_DETAIL_PROP, dict))
        return result

    @hazard_detail.setter
    def hazard_detail(self, v: HazardDetail | None) -> None:
        self._set_property(ITEM_HAZARD_DETAIL_PROP, map_opt(lambda x: x.to_dict(), v))

    @property
    def impact_detail(self) -> ImpactDetail | None:
        """The details of the impact."""
        result = map_opt(ImpactDetail.from_dict, self._get_property(ITEM_IMPACT_DETAIL_PROP, dict))
        return result

    @impact_detail.setter
    def impact_detail(self, v: ImpactDetail | None) -> None:
        self._set_property(ITEM_IMPACT_DETAIL_PROP, map_opt(lambda x: x.to_dict(), v))

    @property
    def response_detail(self) -> ResponseDetail | None:
        """The details of the response."""
        result = map_opt(ResponseDetail.from_dict, self._get_property(ITEM_RESPONSE_DETAIL_PROP, dict))
        return result

    @response_detail.setter
    def response_detail(self, v: ResponseDetail | None) -> None:
        self._set_property(ITEM_RESPONSE_DETAIL_PROP, map_opt(lambda x: x.to_dict(), v))

    @property
    def src_event_id(self) -> str:
        """Source event ID"""
        return self.properties.get(ITEM_SOURCE_EVENT_ID_PROP)

    @src_event_id.setter
    def src_event_id(self, v: str):
        self.properties[ITEM_SOURCE_EVENT_ID_PROP] = v

    @property
    def episode_number(self) -> int:
        """The episode number."""
        return self.properties.get(ITEM_EPISODE_NUMBER_PROP, 0) or 0

    @episode_number.setter
    def episode_number(self, v: int) -> None:
        self.properties[ITEM_EPISODE_NUMBER_PROP] = v

    @classmethod
    def get_schema_uri(cls) -> str:
        return SCHEMA_URI

    @classmethod
    def ext(cls, obj: T, add_if_missing: bool = False) -> MontyExtension[T]:
        """Extends the given STAC Object with properties from the :stac-ext:`Monty
        Extension <monty>`.

        This extension can be applied to instances of :class:`~pystac.Collection`,
        :class:`~pystac.Item`.

        Raises:

            pystac.ExtensionTypeError : If an invalid object type is passed.
        """
        if isinstance(obj, pystac.Collection):
            cls.ensure_has_extension(obj, add_if_missing)
            return cast(MontyExtension[T], CollectionMontyExtension(obj))
        if isinstance(obj, pystac.Item):
            cls.ensure_has_extension(obj, add_if_missing)
            return cast(MontyExtension[T], ItemMontyExtension(obj))
        elif isinstance(obj, item_assets.AssetDefinition):
            cls.ensure_owner_has_extension(obj, add_if_missing)
            return cast(MontyExtension[T], ItemAssetsMontyExtension(obj))
        else:
            raise pystac.ExtensionTypeError(cls._ext_error_message(obj))

    @staticmethod
    def enable_extension() -> None:
        # Add monty property to ItemExt
        setattr(pystac.extensions.ext.ItemExt, "monty", property(lambda self: MontyExtension.ext(self)))


class CollectionMontyExtension(MontyExtension[pystac.Collection]):
    """A concrete implementation of :class:`MontyExtension` on an
    :class:`~pystac.Collection` that extends the properties of the Item to include
    properties defined in the :stac-ext:`Monty Extension <monty>`.

    This class should generally not be instantiated directly. Instead, call
    :meth:`MontyExtension.ext` on an :class:`~pystac.Collection` to extend it.
    """

    collection: pystac.Collection
    properties: dict[str, Any]

    def __init__(self, collection: pystac.Collection):
        self.collection = collection
        self.properties = collection.extra_fields

    def __repr__(self) -> str:
        return f"<CollectionMontyExtension Item id={self.collection.id}>"


class ItemMontyExtension(MontyExtension[pystac.Item]):
    """A concrete implementation of :class:`MontyExtension` on an
    :class:`~pystac.Item` that extends the properties of the Item to include properties
    defined in the :stac-ext:`Monty Extension <monty>`.

    This class should generally not be instantiated directly. Instead, call
    :meth:`MontyExtension.ext` on an :class:`~pystac.Item` to extend it.
    """

    item: pystac.Item
    properties: dict[str, Any]

    def __init__(self, item: pystac.Item):
        self.item = item
        self.properties = item.properties

    def is_source_event(self) -> bool:
        """Indicates if the item is a source event."""
        return MontyRoles.SOURCE in self.item.properties["roles"] and MontyRoles.EVENT in self.item.properties["roles"]

    def is_source_hazard(self) -> bool:
        """Indicates if the item is a source hazard."""
        return MontyRoles.SOURCE in self.item.properties["roles"] and MontyRoles.HAZARD in self.item.properties["roles"]

    def is_source_impact(self) -> bool:
        """Indicates if the item is a source impact."""
        return MontyRoles.SOURCE in self.item.properties["roles"] and MontyRoles.IMPACT in self.item.properties["roles"]

    def is_source_response(self) -> bool:
        """Indicates if the item is a source response."""
        return MontyRoles.SOURCE in self.item.properties["roles"] and MontyRoles.RESPONSE in self.item.properties["roles"]

    def __repr__(self) -> str:
        return f"<ItemMontyExtension Item id={self.item.id}>"


class ItemAssetsMontyExtension(MontyExtension[item_assets.AssetDefinition]):
    properties: dict[str, Any]
    asset_defn: item_assets.AssetDefinition

    def __init__(self, item_asset: item_assets.AssetDefinition):
        self.asset_defn = item_asset
        self.properties = item_asset.properties


class MontyExtensionHooks(ExtensionHooks):
    schema_uri: str = SCHEMA_URI
    prev_extension_ids = {
        "monty",
        # "https://stac-extensions.github.io/monty/v1.0.0/schema.json",
        # "https://stac-extensions.github.io/monty/v2.0.0/schema.json",
        # "https://stac-extensions.github.io/monty/v2.1.0/schema.json",
    }
    stac_object_types = {
        pystac.STACObjectType.COLLECTION,
        pystac.STACObjectType.ITEM,
    }


MONTY_EXTENSION_HOOKS: ExtensionHooks = MontyExtensionHooks()
