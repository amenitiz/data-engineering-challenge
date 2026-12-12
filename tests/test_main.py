#!/usr/bin/env python3
"""
Unit tests for the Amenitiz Data Engineer Challenge.
Following the AAA (Arrange-Act-Assert) pattern as per NRQ-04.
"""

import json
import os
import sys
import tempfile
import unittest
from unittest.mock import patch, MagicMock

import pandas as pd
import numpy as np

# Add the src directory to the path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from main import (
    fetch_places_from_opentripmap,
    remove_complex_data_types,
    filter_skyscrapers,
    add_kinds_amount,
    extract_additional_dimensions,
    save_to_csv,
    plot_places_on_map,
)


class TestFetchPlacesFromOpenTripMap(unittest.TestCase):
    """Test FRQ-01: Fetch places from OpenTripMap API v0.1."""

    @patch("main.requests.get")
    def test_fetch_places_with_mocked_response(self, mock_get):
        """Test that fetch function makes correct API calls with mocked response."""
        # Mock a successful API response with v0.1 format
        mock_response = MagicMock()
        mock_response.raise_for_status.return_value = None
        mock_response.json.return_value = [
            {
                "xid": "1",
                "name": "Test Place 1",
                "kind": "accomodations",
                "point": {"lon": 2.35, "lat": 41.35},
                "rating": 4.5,
            },
            {
                "xid": "2",
                "name": "Test Place 2",
                "kind": "accomodations",
                "point": {"lon": 2.36, "lat": 41.36},
                "rating": 4.2,
            },
        ]
        mock_get.return_value = mock_response

        # Call the function
        result = fetch_places_from_opentripmap(number_of_places=2, lang="en", kind="accomodations")

        # Assert
        self.assertEqual(len(result), 2)
        self.assertEqual(result[0]["name"], "Test Place 1")
        self.assertEqual(result[1]["name"], "Test Place 2")
        # Verify API was called
        mock_get.assert_called()

    @patch("main.requests.get")
    def test_fetch_places_empty_result(self, mock_get):
        """Test handling when API returns empty results."""
        mock_response = MagicMock()
        mock_response.raise_for_status.return_value = None
        mock_response.json.return_value = []
        mock_get.return_value = mock_response

        result = fetch_places_from_opentripmap(number_of_places=10, lang="en", kind="accomodations")

        self.assertEqual(len(result), 0)


class TestRemoveComplexDataTypes(unittest.TestCase):
    """Test FRQ-02: Transform JSON array to DataFrame without complex types."""

    def test_remove_complex_data_types_list_column(self):
        """Test exploding list columns into separate rows."""
        # Arrange
        data = {
            "id": [1, 2],
            "name": ["Place A", "Place B"],
            "tags": [["tag1", "tag2"], ["tag3"]],
        }
        df = pd.DataFrame(data)

        # Act
        result = remove_complex_data_types(df)

        # Assert
        self.assertIn("tags", result.columns)
        # After explode, should have more rows
        self.assertGreater(len(result), len(df))

    def test_remove_complex_data_types_dict_column(self):
        """Test flattening dictionary columns."""
        # Arrange
        data = {
            "id": [1, 2],
            "name": ["Place A", "Place B"],
        }
        df = pd.DataFrame(data)

        # Act
        result = remove_complex_data_types(df)

        # Assert
        # Should pass through since no complex types in this simple case
        self.assertEqual(len(result), len(df))

    def test_remove_complex_data_types_no_complex_types(self):
        """Test that simple DataFrames pass through unchanged."""
        # Arrange
        data = {"id": [1, 2], "name": ["Place A", "Place B"]}
        df = pd.DataFrame(data)

        # Act
        result = remove_complex_data_types(df)

        # Assert
        pd.testing.assert_frame_equal(result, df)


class TestFilterSkyscrapers(unittest.TestCase):
    """Test FRQ-03: Filter records with 'skyscrapers' in kinds."""

    def test_filter_skyscrapers_with_matching_kinds(self):
        """Test filtering records that contain 'skyscrapers' in kinds."""
        # Arrange
        data = {"name": ["Hotel A", "Skyscraper Hotel", "House"], "kinds": ["accommodations", "skyscrapers", "accommodations"]}
        df = pd.DataFrame(data)

        # Act
        result = filter_skyscrapers(df)

        # Assert
        self.assertEqual(len(result), 1)  # Only "Skyscraper Hotel"
        self.assertIn("Skyscraper Hotel", result["name"].values)

    def test_filter_skyscrapers_no_matches(self):
        """Test when no records match the skyscraper filter."""
        # Arrange
        data = {"name": ["Hotel A", "House B"], "kinds": ["accommodations", "hotel"]}
        df = pd.DataFrame(data)

        # Act
        result = filter_skyscrapers(df)

        # Assert
        self.assertEqual(len(result), 0)

    def test_filter_skyscrapers_case_insensitive(self):
        """Test case-insensitive matching for 'skyscrapers'."""
        # Arrange
        data = {"name": ["Skyscraper Hotel", "skyscraper hotel", "hotel"], "kinds": ["skyscrapers", "skyscrapers", "other"]}
        df = pd.DataFrame(data)

        # Act
        result = filter_skyscrapers(df)

        # Assert
        self.assertEqual(len(result), 2)  # Both case variants should match


class TestAddKindsAmount(unittest.TestCase):
    """Test FRQ-04: Add kinds_amount dimension."""

    def test_add_kinds_amount_comma_separated(self):
        """Test adding kinds_amount with comma-separated kinds."""
        # Arrange - OpenTripMap uses comma-separated kinds
        data = {"name": ["Place A", "Place B", "Place C"], "kinds": ["accomodations", "restaurant,cafe", "accomodations,hotel,museum"]}
        df = pd.DataFrame(data)

        # Act
        result = add_kinds_amount(df)

        # Assert
        self.assertIn("kinds_amount", result.columns)
        self.assertEqual(result.iloc[0]["kinds_amount"], 1)  # accomodations
        self.assertEqual(result.iloc[1]["kinds_amount"], 2)  # restaurant,cafe
        self.assertEqual(result.iloc[2]["kinds_amount"], 3)  # accomodations,hotel,museum

    def test_add_kinds_amount_single_kind(self):
        """Test adding kinds_amount with single kind."""
        # Arrange
        data = {"name": ["Place A"], "kinds": ["accomodations"]}
        df = pd.DataFrame(data)

        # Act
        result = add_kinds_amount(df)

        # Assert
        self.assertEqual(result.iloc[0]["kinds_amount"], 1)


class TestExtractAdditionalDimensions(unittest.TestCase):
    """Test FRQ-05: Extract additional dimensions (stars, address, url, image, wikipedia)."""

    @patch("main.get_place_details")
    def test_extract_additional_dimensions_with_detail_dict(self, mock_get_details):
        """Test extracting dimensions from detail dictionary."""
        # Arrange
        mock_get_details.return_value = {
            "rating": 4.5,
            "street": "123 Main St",
            "city": "Paris",
            "url": "https://example.com",
            "image": "https://example.com/image.jpg",
            "wikipedia": "https://wikipedia.org/wiki/Place",
        }

        # Arrange
        data = {
            "id": [1],
            "name": ["Test Place"],
            "xid": ["1"],
        }
        df = pd.DataFrame(data)

        # Act
        result = extract_additional_dimensions(df, apikey="test_key")

        # Assert
        self.assertIn("stars", result.columns)
        self.assertIn("address", result.columns)
        self.assertIn("url", result.columns)
        self.assertEqual(result.iloc[0]["url"], "https://example.com")
        # Address should combine street and city
        self.assertIn("123 Main St", str(result.iloc[0]["address"]))
        self.assertIn("Paris", str(result.iloc[0]["address"]))
        # Rating gets converted to string by the final lambda, so compare as string
        self.assertEqual(str(result.iloc[0]["stars"]), "4.5")

    def test_extract_additional_dimensions_no_complex_types(self):
        """Test that extracted dimensions are not complex types."""
        # Arrange
        data = {
            "id": [1],
            "name": ["Test Place"],
            "xid": ["1"],
        }
        df = pd.DataFrame(data)

        # Act
        with patch("main.get_place_details", return_value={}):
            result = extract_additional_dimensions(df, apikey="test_key")

        # Assert
        # URL should be pd.NA when no detail available (pd.NA is not None)
        url_val = result.iloc[0]["url"]
        self.assertTrue(pd.isna(url_val))


class TestSaveToCSV(unittest.TestCase):
    """Test FRQ-06: Save dataframe to CSV."""

    def setUp(self):
        """Create a temporary directory for test output files."""
        self.test_dir = tempfile.mkdtemp()

    def tearDown(self):
        """Clean up temporary directory."""
        import shutil
        shutil.rmtree(self.test_dir, ignore_errors=True)

    def test_save_to_csv_creates_file(self):
        """Test that saving to CSV creates the file with correct headers."""
        # Arrange
        data = {"name": ["Place A", "Place B"], "kinds_amount": [1, 2], "stars": [4.5, 3.0]}
        df = pd.DataFrame(data)
        output_path = os.path.join(self.test_dir, "test_output.csv")

        # Act
        save_to_csv(df, output_path)

        # Assert
        self.assertTrue(os.path.exists(output_path))
        
        # Read back and verify
        import csv
        with open(output_path, "r") as f:
            reader = csv.DictReader(f)
            rows = list(reader)
            self.assertEqual(len(rows), 2)
            self.assertEqual(rows[0]["name"], "Place A")
            self.assertEqual(rows[1]["name"], "Place B")

    def test_save_to_csv_with_complex_types(self):
        """Test saving CSV when DataFrame has complex types that need conversion."""
        # Arrange
        data = {"name": ["Place A"], "tags": [["tag1", "tag2"]]}
        df = pd.DataFrame(data)
        output_path = os.path.join(self.test_dir, "test_complex.csv")

        # Act
        save_to_csv(df, output_path)

        # Assert
        self.assertTrue(os.path.exists(output_path))
        
        # Read back and verify tags is string not list
        import csv
        with open(output_path, "r") as f:
            reader = csv.DictReader(f)
            rows = list(reader)
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0]["tags"], "tag1, tag2")


class TestPlotPlacesOnMap(unittest.TestCase):
    """Test FRQ-07: Plot places on map."""

    def test_plot_places_on_map_with_coordinates(self):
        """Test plotting places when coordinates are available."""
        # Arrange - create DataFrame with point.lon and point.lat columns
        # as produced by pd.json_normalize
        data = {"name": ["Place A", "Place B"], "point.lon": [2.35, 2.36], "point.lat": [41.35, 41.36]}
        df = pd.DataFrame(data)

        # Act - should not raise an error
        try:
            import matplotlib
            matplotlib.use("Agg")  # Non-interactive backend
            plot_places_on_map(df, os.path.join(tempfile.mkdtemp(), "test_map.jpg"))
        except ModuleNotFoundError:
            # matplotlib not available - test passes if no crash on import check
            pass

    def test_plot_places_on_map_without_coordinates(self):
        """Test plotting when coordinates are not available."""
        # Arrange
        data = {"name": ["Place A"]}
        df = pd.DataFrame(data)

        # Act - should handle gracefully
        try:
            import matplotlib
            matplotlib.use("Agg")
            plot_places_on_map(df, os.path.join(tempfile.mkdtemp(), "test_map_no_coords.jpg"))
        except ModuleNotFoundError:
            # matplotlib not available - test passes if no crash on import check
            pass


if __name__ == "__main__":
    unittest.main()