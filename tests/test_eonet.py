import unittest
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from src.eonet import collect_window, count_events, monthly_windows


class ExtractionTests(unittest.TestCase):
    def test_partial_months_include_leap_day_without_overlap(self):
        self.assertEqual(
            list(monthly_windows(date(2024, 2, 27), date(2024, 3, 2))),
            [(date(2024, 2, 27), date(2024, 2, 29)), (date(2024, 3, 1), date(2024, 3, 2))],
        )

    def test_inverted_window_fails(self):
        with self.assertRaises(ValueError):
            list(monthly_windows(date(2025, 2, 1), date(2025, 1, 1)))

    def test_empty_window_is_valid_but_wrong_contract_fails(self):
        self.assertEqual(count_events(b'{"events": []}'), 0)
        with self.assertRaises(ValueError):
            count_events(b'{"message": "error"}')

    @patch("src.eonet.fetch_window")
    def test_landing_preserves_original_bytes_as_separate_snapshots(self, fetch):
        fetch.return_value = b'{\n  "events": [{"id": "evento-1"}]\n}\n'
        with TemporaryDirectory() as folder:
            landing = Path(folder)
            args = (landing, "wildfires", date(2025, 1, 1), date(2025, 1, 31))
            first, count = collect_window(*args)
            second, _ = collect_window(*args)
            self.assertNotEqual(first, second)
            self.assertEqual(count, 1)
            self.assertEqual(first.read_bytes(), fetch.return_value)
            self.assertEqual(first.parent, landing / "wildfires" / "janela=2025-01-01_2025-01-31")
            self.assertEqual(sorted(first.parent.iterdir()), sorted((first, second)))


if __name__ == "__main__":
    unittest.main()
