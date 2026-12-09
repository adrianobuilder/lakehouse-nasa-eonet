import unittest
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from src.eonet import collect_window, count_events, monthly_windows, refresh_windows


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
    def test_landing_reuses_unchanged_json_and_preserves_changed_snapshots(self, fetch):
        original = b'{\n  "events": [{"id": "evento-1"}]\n}\n'
        revisado = b'{"events": [{"id": "evento-1", "title": "Revisado"}]}'
        fetch.side_effect = [original, b'{"events":[{"id":"evento-1"}]}', revisado]
        with TemporaryDirectory() as folder:
            landing = Path(folder)
            args = (landing, "wildfires", date(2025, 1, 1), date(2025, 1, 31))
            first, count = collect_window(*args)
            second, _ = collect_window(*args)
            third, _ = collect_window(*args)
            self.assertEqual(first, second)
            self.assertNotEqual(first, third)
            self.assertEqual(count, 1)
            self.assertEqual(first.read_bytes(), original)
            self.assertEqual(third.read_bytes(), revisado)
            self.assertEqual(first.parent, landing / "wildfires" / "janela=2025-01-01_2025-01-31")
            self.assertEqual(set(first.parent.iterdir()), {first, third})

    @patch("src.eonet.fetch_window", return_value=b'{"events": []}')
    def test_incremental_fetches_missing_and_current_windows_only(self, fetch):
        start, end = date(2025, 1, 1), date(2025, 3, 31)
        windows = list(monthly_windows(start, end))
        today = date(2025, 3, 15)
        with TemporaryDirectory() as folder:
            landing = Path(folder)
            collect_window(landing, "wildfires", *windows[0])
            fetch.reset_mock()

            consulted, written = refresh_windows(landing, "wildfires", windows, "incremental", today)
            self.assertEqual(consulted, {"2025-02-01": 0, "2025-03-01": 0})
            self.assertEqual(len(written), 2)
            self.assertEqual([call.args[1:] for call in fetch.call_args_list], windows[1:])

            fetch.reset_mock()
            consulted, written = refresh_windows(landing, "wildfires", windows, "incremental", today)
            fetch.assert_called_once_with("wildfires", *windows[2])
            self.assertEqual(consulted, {"2025-03-01": 0})
            self.assertFalse(written)

            fetch.reset_mock()
            self.assertEqual(refresh_windows(landing, "wildfires", windows, "incremental", date(2025, 4, 1)), ({}, set()))
            fetch.assert_not_called()

    @patch("src.eonet.fetch_window", return_value=b'{"events": []}')
    def test_replay_requires_landing_and_forced_refresh_respects_requested_window(self, fetch):
        windows = [(date(2025, 1, 1), date(2025, 1, 31))]
        today = date(2025, 12, 1)
        with TemporaryDirectory() as folder:
            landing = Path(folder)
            with self.assertRaises(FileNotFoundError):
                refresh_windows(landing, "wildfires", windows, "nao", today)
            fetch.assert_not_called()

            refresh_windows(landing, "wildfires", windows, "sim", today)
            fetch.assert_called_once_with("wildfires", *windows[0])
            fetch.reset_mock()
            self.assertEqual(refresh_windows(landing, "wildfires", windows, "nao", today), ({}, set()))
            fetch.assert_not_called()


if __name__ == "__main__":
    unittest.main()
