"""Regression coverage for splitting and publishing New Year logger data."""

from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase, mock

import pandas as pd

from biochar_app.pakbus.core import daily_download
from biochar_app.pakbus.core.archive import VALUE_COLUMNS, promote_accepted_frame
from biochar_app.scripts import gseason_cache_warmer
from biochar_app.scripts.etl import read_logger_data


class NewYearRolloverTests(TestCase):
    def test_publication_targets_the_logger_years_present(self):
        frame = pd.DataFrame({"Datetime": ["2027-01-01T06:45:00Z"]})
        self.assertEqual(daily_download._publication_years(frame), [2026])

        frame.loc[1, "Datetime"] = "2027-01-01T07:00:00Z"
        self.assertEqual(daily_download._publication_years(frame), [2026, 2027])

    def test_etl_recovers_december_evening_from_the_next_utc_archive(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            archive = root / "archive"
            frame = pd.DataFrame({
                "station": "S2T",
                "logger_id": 2,
                "Datetime": ["2026-12-31T23:45:00Z", "2027-01-01T06:45:00Z", "2027-01-01T07:00:00Z"],
                "RecNbr": [1, 2, 3],
                **dict.fromkeys(VALUE_COLUMNS, 1.0),
            })
            promote_accepted_frame(frame, archive_root=archive)
            for year, expected in (
                (2026, ["2026-12-31 16:45", "2026-12-31 23:45"]),
                (2027, ["2027-01-01 00:00"]),
            ):
                output = read_logger_data("S2T", year, data_raw_dir=root, archive_root=archive)
                self.assertIsNotNone(output)
                self.assertEqual(list(output["timestamp"]), list(pd.to_datetime(expected).tz_localize("America/Denver")))

    def test_two_year_publication_builds_both_years_before_restart(self):
        with (
            mock.patch.object(daily_download, "_build_operational_outputs") as build,
            mock.patch.object(daily_download, "warm_standard_gseason_caches") as warm,
            mock.patch.object(daily_download.subprocess, "run") as run,
        ):
            actions = mock.Mock()
            actions.attach_mock(build, "build")
            actions.attach_mock(warm, "warm")
            actions.attach_mock(run, "systemctl")
            build.side_effect = lambda year, path: {"year": year}
            warm.return_value = {"status": "warmed"}
            run.return_value = mock.Mock(returncode=0, stdout="active")
            result = daily_download._publish_operational_update([2026, 2027], Path("/tmp"), restart=True)
            self.assertEqual(build.call_args_list, [
                mock.call(2026, Path("/tmp/operational_update_2026.log")),
                mock.call(2027, Path("/tmp/operational_update.log")),
            ])
            self.assertEqual(result["year_outputs"], [{"year": 2026}, {"year": 2027}])
            self.assertEqual([call[0] for call in actions.mock_calls], [
                "build", "build", "warm", "systemctl", "systemctl",
            ])
            self.assertEqual(result["website_service"], "active")

    def test_cache_checks_include_2027_only_after_data_arrives(self):
        with TemporaryDirectory() as tmp, mock.patch.object(gseason_cache_warmer, "PARQUET_SUMMARY_DIR", tmp):
            self.assertEqual(gseason_cache_warmer.standard_cache_years(), [2023, 2024, 2025, 2026])
            path = Path(tmp) / "15min" / "2027_15min.parquet"
            path.parent.mkdir()
            path.touch()
            self.assertEqual(gseason_cache_warmer.standard_cache_years(), [2023, 2024, 2025, 2026, 2027])
