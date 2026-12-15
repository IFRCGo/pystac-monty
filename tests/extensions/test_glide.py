"""Tests for pystac.tests.extensions.monty"""

import json
import tempfile
import unittest
from os import makedirs
from typing import Union

import pytest
import requests
from parameterized import parameterized

from pystac_monty.extension import MontyExtension
from pystac_monty.geocoding import MockGeocoder
from pystac_monty.hazard_profiles import MontyHazardProfiles
from pystac_monty.sources.common import DataType, File, GenericDataSource, Memory
from pystac_monty.sources.glide import GlideDataSource, GlideTransformer, parse_glide_magnitude
from pystac_monty.sources.utils import save_json_data_into_tmp_file
from pystac_monty.validators.glide import GlideSetValidator
from tests.conftest import get_data_file
from tests.extensions.test_monty import CustomValidator
from tests.utils.test_utils import assert_processing_extension_fields, request_for_schema, validate_correlation_id

CURRENT_SCHEMA_URI = "https://ifrcgo.org/monty-stac-extension/v1.3.0/schema.json"
CURRENT_SCHEMA_MAPURL = "https://raw.githubusercontent.com/IFRCGo/monty-stac-extension/refs/heads/main/json-schema/schema.json"

json_mock_data = {
    "glideset": [
        {
            "comments": "Glide test comments",
            "year": 2024,
            "docid": 23388,
            "latitude": 38.6013316868745,
            "homeless": 0,
            "source": "GDACS",
            "idsource": "",
            "killed": 0,
            "affected": 0,
            "duration": 8,
            "number": "2024-000199",
            "injured": 0,
            "month": 10,
            "geocode": "ESP",
            "location": "Spain",
            "magnitude": "0",
            "time": "",
            "id": "",
            "event": "FL",
            "day": 27,
            "status": "A",
            "longitude": -3.41102534556838,
        }
    ]
}

DATA_FILE = save_json_data_into_tmp_file(json_mock_data)


def load_scenarios(
    scenarios: Union[list[tuple[str, str]], tempfile._TemporaryFileWrapper],
) -> list[GlideTransformer]:
    transformers = []
    if isinstance(scenarios, tempfile._TemporaryFileWrapper):
        glide_data_source = GlideDataSource(
            data=GenericDataSource(
                source_url="https://www.glidenumber.net/glide/jsonglideset.jsp?level1=ESP&fromyear=2024&toyear=2024&events=FL&number=2024-000199",
                input_data=File(path=DATA_FILE.name, data_type=DataType.FILE),
            )
        )
        geocoder = MockGeocoder()
        transformers.append(GlideTransformer(glide_data_source, geocoder))
    else:
        for scenario in scenarios:
            response = requests.get(scenario[1])
            data = json.loads(response.content)
            glide_data_source = GlideDataSource(
                data=GenericDataSource(source_url=scenario[1], input_data=Memory(content=data, data_type=DataType.MEMORY))
            )
            geocoder = MockGeocoder()
            transformers.append(GlideTransformer(glide_data_source, geocoder))
    return transformers


spain_flood = (
    "spain_flood",
    "https://www.glidenumber.net/glide/jsonglideset.jsp?level1=ESP&fromyear=2024&toyear=2024&events=FL&number=2024-000199",
)


class GlideTest(unittest.TestCase):
    scenarios = [spain_flood]

    def setUp(self) -> None:
        super().setUp()
        self.validator = CustomValidator()
        # create temporary folder
        makedirs(get_data_file("temp/glide"), exist_ok=True)

    @parameterized.expand(load_scenarios(scenarios))
    @pytest.mark.vcr()
    def test_transformer(self, transformer: GlideTransformer) -> None:
        request_for_schema(url=CURRENT_SCHEMA_MAPURL)
        items = transformer.make_items()
        self.assertTrue(len(items) > 0)
        source_event_item = None
        source_hazard_item = None
        for item in items:
            # write pretty json in a temporary folder for manual inspection
            item_path = get_data_file(f"temp/glide/{item.id}.json")
            with open(item_path, "w") as f:
                json.dump(item.to_dict(), f, indent=2)
            item.validate(validator=self.validator)
            assert_processing_extension_fields(item)
            monty_item_ext = MontyExtension.ext(item)
            if monty_item_ext.is_source_event():
                source_event_item = item
            elif monty_item_ext.is_source_hazard():
                source_hazard_item = item

        self.assertIsNotNone(source_event_item)
        self.assertIsNotNone(source_hazard_item)

    @parameterized.expand(load_scenarios(DATA_FILE))
    @pytest.mark.vcr()
    def test_transformer_with_file_data(self, transformer: GlideTransformer) -> None:
        request_for_schema(url=CURRENT_SCHEMA_MAPURL)
        items = transformer.make_items()
        self.assertTrue(len(items) > 0)
        source_event_item = None
        source_hazard_item = None
        for item in items:
            # write pretty json in a temporary folder for manual inspection
            item_path = get_data_file(f"temp/glide/{item.id}.json")
            with open(item_path, "w") as f:
                json.dump(item.to_dict(), f, indent=2)
            item.validate(validator=self.validator)
            assert_processing_extension_fields(item)
            monty_item_ext = MontyExtension.ext(item)
            if monty_item_ext.is_source_event():
                source_event_item = item
            elif monty_item_ext.is_source_hazard():
                source_hazard_item = item

        self.assertIsNotNone(source_event_item)
        self.assertIsNotNone(source_hazard_item)

        # Verify Correlation ID
        hazard_profiles = MontyHazardProfiles()
        event_item_hazard_code = hazard_profiles.get_canonical_hazard_codes(source_event_item)[0].upper()
        validate_correlation_id(source_event_item.properties.get("monty:corr_id"), event_item_hazard_code)
        hazard_item_hazard_code = hazard_profiles.get_canonical_hazard_codes(source_hazard_item)[0].upper()
        validate_correlation_id(source_hazard_item.properties.get("monty:corr_id"), hazard_item_hazard_code)

    @parameterized.expand(load_scenarios(DATA_FILE))
    @pytest.mark.vcr()
    def test_transformer_item_links(self, transformer: GlideTransformer) -> None:
        request_for_schema(url=CURRENT_SCHEMA_MAPURL)
        items = transformer.make_items()
        self.assertTrue(len(items) > 0)
        source_event_item = None
        source_hazard_item = None

        for item in items:
            # write pretty json in a temporary folder for manual inspection
            item_path = get_data_file(f"temp/glide/{item.id}.json")
            with open(item_path, "w") as f:
                json.dump(item.to_dict(), f, indent=2)
            item.validate(validator=self.validator)
            assert_processing_extension_fields(item)
            monty_item_ext = MontyExtension.ext(item)
            if monty_item_ext.is_source_event():
                source_event_item = item
            elif monty_item_ext.is_source_hazard():
                source_hazard_item = item

        self.assertIsNotNone(source_event_item)
        self.assertIsNotNone(source_hazard_item)

        # Verify Related links exists
        event_item_related_items = source_event_item.get_links(rel="related")
        hazard_item_related_items = source_hazard_item.get_links(rel="related")
        event_item_self_link = source_event_item.self_href
        hazard_item_self_link = source_hazard_item.self_href

        self.assertTrue(len(event_item_related_items) > 0)
        self.assertTrue(len(hazard_item_related_items) > 0)

        assert all(link.href is not None and link.href != event_item_self_link for link in event_item_related_items)
        assert all(link.href is not None and link.href != hazard_item_self_link for link in hazard_item_related_items)

        assert event_item_self_link in [item.href for item in hazard_item_related_items]
        assert hazard_item_self_link in [item.href for item in event_item_related_items]

    @parameterized.expand(load_scenarios(scenarios))
    @pytest.mark.vcr()
    def test_event_item_uses_all_codes(self, transformer: GlideTransformer) -> None:
        request_for_schema(url=CURRENT_SCHEMA_MAPURL)
        for item in transformer.get_stac_items():
            # write pretty json in a temporary folder
            item_path = get_data_file(f"temp/glide/{item.id}.json")
            with open(item_path, "w") as f:
                json.dump(item.to_dict(), f, indent=2)
            item.validate(validator=self.validator)
            assert_processing_extension_fields(item)
            monty_item_ext = MontyExtension.ext(item)
            if monty_item_ext.is_source_event():
                # Should contain only the first code (UNDRR-ISC 2025)
                assert len(monty_item_ext.hazard_codes) == 3

    @parameterized.expand(load_scenarios(scenarios))
    @pytest.mark.vcr()
    def test_hazard_item_uses_2025_code_only(self, transformer: GlideTransformer) -> None:
        request_for_schema(url=CURRENT_SCHEMA_MAPURL)
        for item in transformer.get_stac_items():
            # write pretty json in a temporary folder
            item_path = get_data_file(f"temp/glide/{item.id}.json")
            with open(item_path, "w") as f:
                json.dump(item.to_dict(), f, indent=2)
            item.validate(validator=self.validator)
            assert_processing_extension_fields(item)
            monty_item_ext = MontyExtension.ext(item)
            if monty_item_ext.is_source_hazard():
                # Should contain only the first code (UNDRR-ISC 2025)
                assert len(monty_item_ext.hazard_codes) == 1

    @parameterized.expand(load_scenarios(scenarios))
    def test_ifrc_hazard_codes_2025(self, transformer: GlideTransformer):
        request_for_schema(url=CURRENT_SCHEMA_MAPURL)
        # Test consolidated codes
        assert transformer.get_hazard_codes("EQ") == ["GH0101", "nat-geo-ear-gro", "EQ"]
        assert transformer.get_hazard_codes("TC") == ["MH0309", "nat-met-sto-tro", "TC"]

        # Test reclassified tsunami
        assert transformer.get_hazard_codes("TS") == ["MH0705", "nat-geo-ear-tsu", "TS"]

        # Test other disaster types
        assert transformer.get_hazard_codes("FL") == ["MH0600", "nat-hyd-flo-flo", "FL"]
        assert transformer.get_hazard_codes("FF") == ["MH0603", "nat-hyd-flo-fla", "FF"]
        assert transformer.get_hazard_codes("VO") == ["GH0201", "nat-geo-vol-vol", "VO"]
        assert transformer.get_hazard_codes("DR") == ["MH0401", "nat-cli-dro-dro", "DR"]
        assert transformer.get_hazard_codes("HT") == ["MH0501", "nat-met-ext-hea", "HT"]
        assert transformer.get_hazard_codes("CW") == ["MH0502", "nat-met-ext-col", "CW"]
        assert transformer.get_hazard_codes("LS") == ["GH0300", "nat-geo-mmd-lan", "LS"]
        assert transformer.get_hazard_codes("SS") == ["MH0703", "nat-met-sto-sur", "SS"]
        assert transformer.get_hazard_codes("FR") == ["TL0305", "tec-ind-fir-fir", "FR"]
        assert transformer.get_hazard_codes("EP") == ["BI0101", "nat-bio-epi-dis", "EP"]

        # "ET" is refined from comments into Heatwave/Cold Wave
        assert transformer.get_hazard_codes("ET", " (Cold wave)") == ["MH0502", "nat-met-ext-col", "CW"]
        assert transformer.get_hazard_codes("ET", " (Heat wave)") == ["MH0501", "nat-met-ext-hea", "HT"]
        assert transformer.get_hazard_codes("ET", "A Cold Wave occurred in Puncak Jaya, Papua.") == [
            "MH0502",
            "nat-met-ext-col",
            "CW",
        ]
        assert transformer.get_hazard_codes("ET", "cold wave and snow") == ["MH0502", "nat-met-ext-col", "CW"]

    def _make_transformer(self) -> GlideTransformer:
        glide_data_source = GlideDataSource(
            data=GenericDataSource(
                source_url="https://www.glidenumber.net/glide/jsonglideset.jsp",
                input_data=File(path=DATA_FILE.name, data_type=DataType.FILE),
            )
        )
        return GlideTransformer(glide_data_source, MockGeocoder())

    def _make_glideset_row(self, **overrides) -> GlideSetValidator:
        defaults = {
            "comments": "Test event",
            "year": 2024,
            "docid": 1,
            "latitude": 40.0,
            "longitude": -3.0,
            "homeless": 0,
            "source": "Test",
            "idsource": "",
            "killed": 0,
            "affected": 0,
            "duration": 1,
            "number": "2024-000001",
            "injured": 0,
            "month": 1,
            "geocode": "ESP",
            "location": "Spain",
            "magnitude": "0",
            "time": "",
            "id": "",
            "event": "FL",
            "day": 1,
            "status": "A",
        }
        defaults.update(overrides)
        return GlideSetValidator(**defaults)

    def test_get_ac_hazard_codes_tag_match(self):
        transformer = self._make_transformer()

        # Simple tag, no subcategory
        assert transformer.get_ac_hazard_codes("Road accident on the highway (Road)") == [
            "TL0405",
            "tec-tra-roa-roa",
            "AC",
        ]

        # Tag with subcategory
        assert transformer.get_ac_hazard_codes("Warehouse fire in Lagos (Ind: Fire)") == [
            "TL0305",
            "tec-ind-fir-fir",
            "FR",
        ]
        assert transformer.get_ac_hazard_codes("Chemical incident at plant (Ind: Chemical Spill)") == [
            "TL0301",
            "tec-ind-che-che",
            "AC",
        ]

    def test_get_ac_hazard_codes_freetext_fallback(self):
        transformer = self._make_transformer()

        # No trailing "(Category)" tag, must fall back to freetext regexes
        assert transformer.get_ac_hazard_codes("A helicopter crash occurred in the mountains today.") == [
            "TL0401",
            "tec-tra-air-air",
            "AC",
        ]
        assert transformer.get_ac_hazard_codes("The bus collided with a truck causing an accident.") == [
            "TL0405",
            "tec-tra-roa-roa",
            "AC",
        ]
        assert transformer.get_ac_hazard_codes("A ferry capsized off the coast.") == [
            "TL0402",
            "tec-tra-wat-wat",
            "AC",
        ]

    def test_get_ac_hazard_codes_no_match(self):
        transformer = self._make_transformer()

        # Neither a recognized tag nor any freetext pattern matches
        assert transformer.get_ac_hazard_codes("Random incident happened with no further details.") == []
        assert transformer.get_ac_hazard_codes("") == []
        # A trailing tag that isn't in AC_TAG_HAZARD_CODES, and no freetext match either
        assert transformer.get_ac_hazard_codes("Something happened (Unknown)") == []

    def test_country_code_uses_geocoder_fallback_when_geocode_is_dash(self):
        transformer = self._make_transformer()
        # (longitude, latitude) falls inside the MockGeocoder ESP test geometry
        row = self._make_glideset_row(geocode="---", latitude=40.0, longitude=-3.0)

        item = transformer.make_source_event_items(row)

        monty = MontyExtension.ext(item)
        assert monty.country_codes == ["ESP"]

    def test_country_code_uses_geocode_when_not_dash(self):
        transformer = self._make_transformer()
        row = self._make_glideset_row(geocode="ESP")

        item = transformer.make_source_event_items(row)

        monty = MontyExtension.ext(item)
        assert monty.country_codes == ["ESP"]

    def test_geometry_is_point_when_coordinates_exist(self):
        transformer = self._make_transformer()
        row = self._make_glideset_row(latitude=40.0, longitude=-3.0)

        item = transformer.make_source_event_items(row)

        assert item.geometry == {"type": "Point", "coordinates": (-3.0, 40.0)}
        assert item.bbox == [-3.0, 40.0, -3.0, 40.0]

    def test_geometry_is_point_when_only_one_coordinate_is_zero(self):
        transformer = self._make_transformer()
        # TC-2018-000037-FJI has latitude -17.2 and longitude 0.0
        row = self._make_glideset_row(latitude=-17.2, longitude=0.0)

        item = transformer.make_source_event_items(row)

        assert item.geometry["type"] == "Point"

    def test_geometry_falls_back_to_country_when_coordinates_are_zero(self):
        transformer = self._make_transformer()
        # FF-2026-000127-CHN (docid 23874) has latitude 0.0 and longitude 0.0
        row = self._make_glideset_row(latitude=0.0, longitude=0.0, geocode="ESP")

        item = transformer.make_source_event_items(row)

        expected = MockGeocoder().get_geometry_from_iso3("ESP")
        assert item.geometry == expected["geometry"]
        assert item.bbox == expected["bbox"]
        assert MontyExtension.ext(item).country_codes == ["ESP"]

        # The hazard item is a clone of the event item and has the same geometry
        hazard_item = transformer.make_hazard_event_items(item)
        assert hazard_item.geometry == expected["geometry"]
        assert hazard_item.bbox == expected["bbox"]

    def test_item_is_skipped_when_coordinates_are_zero_and_geocode_is_dash(self):
        transformer = self._make_transformer()
        row = self._make_glideset_row(latitude=0.0, longitude=0.0, geocode="---")

        assert transformer.make_source_event_items(row) is None

    def test_item_is_skipped_when_coordinates_are_zero_and_country_is_unknown(self):
        transformer = self._make_transformer()
        # The MockGeocoder has no geometry for this code
        row = self._make_glideset_row(latitude=0.0, longitude=0.0, geocode="XXX")

        assert transformer.make_source_event_items(row) is None

    def test_magnitude_is_a_float_or_absent(self):
        """GeoParquet export needs one type per column: `magnitude` is never a string"""
        transformer = self._make_transformer()

        item = transformer.make_source_event_items(self._make_glideset_row(magnitude="7.1"))
        assert item.properties["magnitude"] == 7.1
        hazard_item = transformer.make_hazard_event_items(item)
        assert hazard_item.properties["magnitude"] == 7.1
        assert MontyExtension.ext(hazard_item).hazard_detail.severity_value == 7.1

        for blank in (" ", "", None, "Category 4"):
            item = transformer.make_source_event_items(self._make_glideset_row(magnitude=blank))
            assert "magnitude" not in item.properties

    def test_unknown_severity_is_null(self):
        """GLIDE gives an empty text or 0 for an unknown magnitude: the severity is null, not -1"""
        transformer = self._make_transformer()

        for unknown in (" ", "", None, "0", 0):
            item = transformer.make_source_event_items(self._make_glideset_row(magnitude=unknown))
            hazard_item = transformer.make_hazard_event_items(item)
            detail = hazard_item.to_dict()["properties"]["monty:hazard_detail"]
            assert detail == {"severity_value": None, "severity_unit": None, "estimate_type": "primary"}


@pytest.mark.parametrize(
    "raw, expected",
    [
        ("7.1", 7.1),
        (" 6 ", 6.0),
        ("0", 0.0),
        (5, 5.0),
        (6.5, 6.5),
        (" ", None),
        ("", None),
        (None, None),
        ("abc", None),
        ("nan", None),
        (True, None),
    ],
)
def test_parse_glide_magnitude(raw, expected):
    assert parse_glide_magnitude(raw) == expected
