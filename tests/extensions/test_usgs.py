"""Tests for pystac.tests.extensions.monty USGS source"""

import json
import unittest
from os import makedirs

import pytest
from parameterized import parameterized

from pystac_monty.extension import MontyExtension
from pystac_monty.geocoding import MockGeocoder, WorldAdministrativeBoundariesGeocoder
from pystac_monty.hazard_profiles import MontyHazardProfiles
from pystac_monty.sources.common import File, USGSDataSourceType
from pystac_monty.sources.gdacs import DataType
from pystac_monty.sources.usgs import USGSDataSource, USGSTransformer
from pystac_monty.validators.usgs import USGSValidator
from tests.conftest import get_data_file
from tests.extensions.test_monty import CustomValidator
from tests.utils.test_utils import assert_processing_extension_fields, request_for_schema, validate_correlation_id

CURRENT_SCHEMA_URI = "https://ifrcgo.org/monty-stac-extension/v1.3.0/schema.json"
CURRENT_SCHEMA_MAPURL = "https://raw.githubusercontent.com/IFRCGo/monty-stac-extension/refs/heads/main/json-schema/schema.json"

geocoder = WorldAdministrativeBoundariesGeocoder(get_data_file("world-administrative-boundaries.fgb"), 0.1)


def load_scenarios(scenarios: list[tuple[str, str, str]]) -> list[USGSTransformer]:
    """Load test scenarios for USGS transformation testing.

    Args:
        scenarios: List of tuples containing (name, event_url, losses_url)

    Returns:
        List of USGSTransformer instances initialized with test data
    """
    transformers = []
    for scenario in scenarios:
        name, event_url, losses_url = scenario

        # Get event data
        event_data = event_url

        # Get losses data if available
        losses_data = None
        if losses_url:
            losses_data = losses_url

        # Create data source and transformer
        data_source = USGSDataSource(
            data=USGSDataSourceType(
                source_url=event_url,
                event_data=File(path=event_data, data_type=DataType.FILE),
                loss_data=File(path=losses_data, data_type=DataType.FILE),
            )
        )
        transformers.append(USGSTransformer(data_source, geocoder))

    return transformers


# Test scenarios containing both event data and losses data
tibetan_plateau_eq = (
    "tibetan_plateau_eq",  # Scenario name
    "./tests/data/usgs/details.json",  # Event File
    "./tests/data/usgs/losses.json",  # Losses File
)

# Test on Venezuela data (event id=us6000t7zp)
venezuela_eq = (
    "venezuela_eq",  # Scenario name
    "./tests/data/usgs/venezuela_details.json",  # Event File
    "./tests/data/usgs/venezuela_losses.json",  # Losses File
)


class USGSTest(unittest.TestCase):
    """Test suite for USGS transformation functionality"""

    scenarios = [tibetan_plateau_eq]

    def setUp(self) -> None:
        """Set up test environment"""
        super().setUp()
        self.validator = CustomValidator()
        # Create temporary folder for test outputs
        makedirs(get_data_file("temp/usgs"), exist_ok=True)

    @parameterized.expand(load_scenarios(scenarios))
    @pytest.mark.vcr()
    def test_transformer(self, transformer: USGSTransformer) -> None:
        """Test USGS transformation to STAC items

        Args:
            transformer: USGSTransformer instance to test

        Tests:
            - Items are created
            - Items validate against schema
            - Source event, hazard and impact items are present
            - Items can be serialized to JSON
        """
        request_for_schema(url=CURRENT_SCHEMA_URI)  # Validate if the schema exists

        # Track items we find
        source_event_item = None
        source_hazard_item = None
        impact_items = []

        for item in transformer.get_stac_items():
            # Write pretty JSON in temporary folder for manual inspection
            item_path = get_data_file(f"temp/usgs/{item.id}.json")
            with open(item_path, "w", encoding="utf-8") as f:
                json.dump(item.to_dict(), f, indent=2, ensure_ascii=False)
            # Validate item against schema
            item.validate(validator=self.validator)
            assert_processing_extension_fields(item)

            # Validate the EQ hazard codes and correlation id
            if item:
                self.assertEqual(item.properties["monty:hazard_codes"], ["GH0101", "nat-geo-ear-gro", "EQ"])
                self.assertIn("GH0101", item.properties["monty:hazard_codes"])
            # Check item type
            monty_item_ext = MontyExtension.ext(item)
            if monty_item_ext.is_source_event():
                source_event_item = item
            elif monty_item_ext.is_source_hazard():
                source_hazard_item = item
            elif monty_item_ext.is_source_impact():
                impact_items.append(item)

        # Verify required items were created
        self.assertIsNotNone(source_event_item)
        self.assertIsNotNone(source_hazard_item)

        # Since we provided losses data, we should have 3 impact items
        self.assertEqual(len(impact_items), 3)

        # Validate specific fields from earthquake extension
        self.assertIn("eq:magnitude", source_event_item.properties)
        self.assertIn("eq:depth", source_event_item.properties)
        self.assertIn("eq:magnitude_type", source_event_item.properties)

        # Verify Correlation ID
        hazard_profiles = MontyHazardProfiles()
        event_item_hazard_code = hazard_profiles.get_canonical_hazard_codes(source_event_item)[0].upper()
        validate_correlation_id(source_event_item.properties.get("monty:corr_id"), event_item_hazard_code)
        hazard_item_hazard_code = hazard_profiles.get_canonical_hazard_codes(source_hazard_item)[0].upper()
        validate_correlation_id(source_hazard_item.properties.get("monty:corr_id"), hazard_item_hazard_code)
        for source_impact_item in impact_items:
            impact_item_hazard_code = hazard_profiles.get_canonical_hazard_codes(source_impact_item)[0].upper()
            validate_correlation_id(source_impact_item.properties.get("monty:corr_id"), impact_item_hazard_code)

    @parameterized.expand(load_scenarios(scenarios))
    @pytest.mark.vcr()
    def test_transformer_item_links(self, transformer: USGSTransformer) -> None:
        """Test USGS transformation to STAC items

        Args:
            transformer: USGSTransformer instance to test

        Tests:
            - Items are created
            - Items validate against schema
            - Source event, hazard and impact items are present
            - Items can be serialized to JSON
        """
        request_for_schema(url=CURRENT_SCHEMA_URI)  # Validate if the schema exists

        # Track items we find
        source_event_item = None
        source_hazard_item = None
        impact_items = []

        for item in transformer.get_stac_items():
            # Write pretty JSON in temporary folder for manual inspection
            item_path = get_data_file(f"temp/usgs/{item.id}.json")
            with open(item_path, "w", encoding="utf-8") as f:
                json.dump(item.to_dict(), f, indent=2, ensure_ascii=False)
            # Validate item against schema
            item.validate(validator=self.validator)
            assert_processing_extension_fields(item)

            # Check item type
            monty_item_ext = MontyExtension.ext(item)
            if monty_item_ext.is_source_event():
                source_event_item = item
            elif monty_item_ext.is_source_hazard():
                source_hazard_item = item
            elif monty_item_ext.is_source_impact():
                impact_items.append(item)

        # Verify required items were created
        self.assertIsNotNone(source_event_item)
        self.assertIsNotNone(source_hazard_item)

        # Since we provided losses data, we should have 3 impact items
        self.assertEqual(len(impact_items), 3)

        # Validate specific fields from earthquake extension
        self.assertIn("eq:magnitude", source_event_item.properties)
        self.assertIn("eq:depth", source_event_item.properties)
        self.assertIn("eq:magnitude_type", source_event_item.properties)

        # Verify Related links exists
        event_item_related_items = source_event_item.get_links(rel="related")
        hazard_item_related_items = source_hazard_item.get_links(rel="related")
        impact_item_related_items = impact_items[-1].get_links(rel="related")
        event_item_self_link = source_event_item.self_href
        hazard_item_self_link = source_hazard_item.self_href
        impact_item_self_link = impact_items[-1].self_href

        self.assertTrue(len(event_item_related_items) > 0)
        self.assertTrue(len(hazard_item_related_items) > 0)
        self.assertTrue(len(impact_item_related_items) > 0)

        assert all(link.href is not None and link.href != event_item_self_link for link in event_item_related_items)
        assert all(link.href is not None and link.href != hazard_item_self_link for link in hazard_item_related_items)
        assert all(link.href is not None and link.href != impact_item_self_link for link in impact_item_related_items)

        assert event_item_self_link in [item.href for item in hazard_item_related_items]
        assert hazard_item_self_link in [item.href for item in event_item_related_items]
        assert event_item_self_link in [item.href for item in impact_item_related_items]
        assert impact_item_self_link in [item.href for item in event_item_related_items]

    def test_no_losses_data(self) -> None:
        """Test transformer behavior when no losses data is provided

        Tests that:
            - Only event and hazard items are created
            - No impact items are created
            - Items still validate
        """
        event_data = tibetan_plateau_eq[1]
        data_source = USGSDataSource(
            data=USGSDataSourceType(
                source_url=tibetan_plateau_eq[1],
                event_data=File(path=event_data, data_type=DataType.FILE),
            )
        )
        transformer = USGSTransformer(data_source, geocoder)

        found_event = False
        found_hazard = False
        for item in transformer.get_stac_items():
            monty_item_ext = MontyExtension.ext(item)
            if monty_item_ext.is_source_event():
                found_event = True
            elif monty_item_ext.is_source_hazard():
                found_hazard = True
            else:
                self.fail("Unexpected item type found")

            item.validate(validator=self.validator)
            assert_processing_extension_fields(item)

        self.assertTrue(found_event)
        self.assertTrue(found_hazard)

    def test_product_content_files_are_attached_as_assets(self) -> None:
        """The documented USGS product files should survive validation and become STAC assets."""
        data_source = USGSDataSource(
            data=USGSDataSourceType(
                source_url=tibetan_plateau_eq[1],
                event_data=File(path=tibetan_plateau_eq[1], data_type=DataType.FILE),
                loss_data=File(path=tibetan_plateau_eq[2], data_type=DataType.FILE),
            )
        )
        items = USGSTransformer(data_source, geocoder).make_items()

        event_item = next(item for item in items if MontyExtension.ext(item).is_source_event())
        hazard_item = next(item for item in items if MontyExtension.ext(item).is_source_hazard())
        impact_items = [item for item in items if MontyExtension.ext(item).is_source_impact()]

        # The hazard item has the ShakeMap assets of the source doc, with the documented keys and files.
        expected_shakemap_assets = {
            "intensity_map": ("download/intensity.jpg", "image/jpeg"),
            "intensity_overlay": ("download/intensity_overlay.png", "image/png"),
            "pga_map": ("download/pga.jpg", "image/jpeg"),
            "pgv_map": ("download/pgv.jpg", "image/jpeg"),
            "mmi_contours": ("download/cont_mi.json", "application/geo+json"),
            "grid": ("download/grid.xml", "application/xml"),
            "uncertainty": ("download/uncertainty.xml", "application/xml"),
            "stations": ("download/stationlist.json", "application/json"),
            "rupture": ("download/rupture.json", "application/json"),
        }
        self.assertEqual(set(hazard_item.assets), {"source", *expected_shakemap_assets})
        for key, (file, media_type) in expected_shakemap_assets.items():
            asset = hazard_item.assets[key]
            self.assertTrue(asset.href.startswith("https://earthquake.usgs.gov/realtime/product/shakemap/"), asset.href)
            self.assertTrue(asset.href.endswith(file), asset.href)
            self.assertEqual(asset.media_type, media_type)

        # The event item has no product files.
        self.assertEqual(set(event_item.assets), {"source"})

        # PAGER files stay on the impact items as the curated pager_* assets (#264), without duplicates.
        self.assertTrue(impact_items)
        for impact_item in impact_items:
            self.assertIn("pager_onepager", impact_item.assets)
            self.assertFalse([key for key in impact_item.assets if key.startswith("losspager_")])
            self.assertTrue(
                impact_item.assets["pager_onepager"].href.startswith("https://earthquake.usgs.gov/realtime/product/losspager/")
            )

    def test_event_hazard_impact_country_codes_are_consistent(self) -> None:
        """Regression test for https://github.com/IFRCGo/pystac-monty/issues/167

        The event and hazard items must resolve a real ISO3 country code for the
        epicenter (not fall back to the non-spec "UNK" placeholder), and that code
        must be consistent with the countries impact items derive from PAGER losses.
        """
        data_source = USGSDataSource(
            data=USGSDataSourceType(
                source_url=venezuela_eq[1],
                event_data=File(path=venezuela_eq[1], data_type=DataType.FILE),
                loss_data=File(path=venezuela_eq[2], data_type=DataType.FILE),
            )
        )
        transformer = USGSTransformer(data_source, geocoder)

        source_event_item = None
        source_hazard_item = None
        impact_items = []
        for item in transformer.get_stac_items():
            item.validate(validator=self.validator)
            assert_processing_extension_fields(item)
            monty_item_ext = MontyExtension.ext(item)
            if monty_item_ext.is_source_event():
                source_event_item = item
            elif monty_item_ext.is_source_hazard():
                source_hazard_item = item
            elif monty_item_ext.is_source_impact():
                impact_items.append(item)

        self.assertIsNotNone(source_event_item)
        self.assertIsNotNone(source_hazard_item)
        self.assertTrue(impact_items)

        event_country_codes = MontyExtension.ext(source_event_item).country_codes
        hazard_country_codes = MontyExtension.ext(source_hazard_item).country_codes

        self.assertEqual(event_country_codes, ["VEN"])
        self.assertEqual(hazard_country_codes, ["VEN"])
        for impact_item in impact_items:
            self.assertEqual(MontyExtension.ext(impact_item).country_codes, ["VEN"])

    def test_no_impact_items_without_losses(self) -> None:
        """PAGER alerts.json is not mapped (issue #200): without losses.json, no impact items are created"""
        data_source = USGSDataSource(
            data=USGSDataSourceType(
                source_url=venezuela_eq[1],
                event_data=File(path=venezuela_eq[1], data_type=DataType.FILE),
            )
        )
        transformer = USGSTransformer(data_source, geocoder)

        items = list(transformer.get_stac_items())
        self.assertTrue(items)
        for item in items:
            item.validate(validator=self.validator)
            self.assertFalse(MontyExtension.ext(item).is_source_impact())
            self.assertNotIn("-alert-", item.id)

    @parameterized.expand(load_scenarios(scenarios))
    def test_pager_asset_urls(self, transformer: USGSTransformer) -> None:
        """PAGER asset hrefs come from the losspager product contents (issue #263)"""
        base = "https://earthquake.usgs.gov/realtime/product/losspager/us6000pi9w/us/1736298524449"
        impact_items = [item for item in transformer.get_stac_items() if MontyExtension.ext(item).is_source_impact()]
        self.assertTrue(impact_items)

        for impact_item in impact_items:
            alert_file = "alertfatal.pdf" if "-fatalities-" in impact_item.id else "alertecon.pdf"
            self.assertEqual(impact_item.assets["pager_onepager"].href, f"{base}/onepager.pdf")
            self.assertEqual(impact_item.assets["pager_exposure"].href, f"{base}/json/exposures.json")
            self.assertEqual(impact_item.assets["pager_alert"].href, f"{base}/{alert_file}")

    # def test_invalid_event_data(self) -> None:
    #     """Test handling of invalid event data

    #     Tests that appropriate errors are raised for:
    #         - Missing required fields
    #         - Invalid field types
    #         - Malformed JSON
    #     """
    #     # Test missing required fields
    #     invalid_data = "{}"
    #     data_source = USGSDataSource("test_url", invalid_data)
    #     transformer = USGSTransformer(data_source, geocoder)

    #     with self.assertRaises(KeyError):
    #         transformer.make_items()

    #     # Test invalid JSON
    #     invalid_json = "{"
    #     with self.assertRaises(json.JSONDecodeError):
    #         USGSDataSource("test_url", invalid_json)

    def test_invalid_losses_data(self) -> None:
        """Test handling of invalid losses data

        Tests that:
            - Invalid losses data doesn't prevent event/hazard creation
            - Appropriate errors are raised
            - Valid items are still created
        """
        # Get valid event data
        event_data = tibetan_plateau_eq[1]

        # Test with invalid losses JSON
        # invalid_losses = ""
        # with self.assertRaises(json.JSONDecodeError):
        #     USGSDataSource("test_url", event_data, invalid_losses)

        # Test with empty losses data - should still create event and hazard
        empty_losses = "./tests/data/usgs/empty_losses.json"
        data_source = USGSDataSource(
            data=USGSDataSourceType(
                source_url="test_url",
                event_data=File(path=event_data, data_type=DataType.FILE),
                loss_data=File(path=empty_losses, data_type=DataType.FILE),
            )
        )
        transformer = USGSTransformer(data_source, geocoder)
        items = transformer.make_items()

        self.assertEqual(len(items), 2)  # Should still get event and hazard

    @parameterized.expand(load_scenarios(scenarios))
    @pytest.mark.vcr()
    def test_event_item_uses_all_codes(self, transformer: USGSTransformer) -> None:
        request_for_schema(url=CURRENT_SCHEMA_URI)  # Validate if the schema exists

        for item in transformer.get_stac_items():
            # write pretty json in a temporary folder
            item_path = get_data_file(f"temp/usgs/{item.id}.json")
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
    def test_hazard_item_uses_2025_code(self, transformer: USGSTransformer) -> None:
        request_for_schema(url=CURRENT_SCHEMA_URI)  # Validate if the schema exists

        for item in transformer.get_stac_items():
            # write pretty json in a temporary folder
            item_path = get_data_file(f"temp/usgs/{item.id}.json")
            with open(item_path, "w") as f:
                json.dump(item.to_dict(), f, indent=2)
            item.validate(validator=self.validator)
            assert_processing_extension_fields(item)
            monty_item_ext = MontyExtension.ext(item)
            if monty_item_ext.is_source_hazard():
                # Should contain code based on UNDRR-ISC 2025
                self.assertTrue(monty_item_ext.hazard_codes[0] == "GH0101")


def _usgs_event_data() -> dict:
    with open("./tests/data/usgs/details.json", encoding="utf-8") as f:
        return json.load(f)


@pytest.mark.parametrize(
    "shakemap, coordinates, expected",
    [
        (True, None, "shakemap"),
        (False, [86.5, 29.0, 10.0], 10.0),
        (False, [86.5, 29.0, None], None),
        (False, [86.5, 29.0], None),
    ],
)
def test_eq_depth_is_a_float_or_absent(shakemap, coordinates, expected):
    """GeoParquet export needs one type per column: `eq:depth` is never a placeholder string"""
    data = _usgs_event_data()
    if not shakemap:
        data["properties"]["products"].pop("shakemap", None)
    if coordinates is not None:
        data["geometry"]["coordinates"] = coordinates
    item_data = USGSValidator(**data)
    transformer = load_scenarios([tibetan_plateau_eq])[0]
    transformer.geocoder = MockGeocoder()

    item = transformer.make_source_event_item(item_data)

    if expected == "shakemap":
        expected = float(item_data.properties.products.shakemap[0].properties.depth)
    if expected is None:
        assert "eq:depth" not in item.properties
    else:
        assert isinstance(item.properties["eq:depth"], float)
        assert item.properties["eq:depth"] == expected
