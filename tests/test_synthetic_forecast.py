import csv
import hashlib
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from shapely import wkt
from shapely.geometry import Point


def run_forecast(output_dir):
    repo = Path(__file__).resolve().parents[1]
    result = subprocess.run(
        [sys.executable, str(repo / "synthetic_forecast.py"), "--output-dir", output_dir],
        check=True,
        stdout=subprocess.PIPE,
        text=True,
        timeout=15,
    )
    prefix = "FORECAST_SYNTHETIC_RESULT "
    evidence = json.loads(
        next(line[len(prefix):] for line in result.stdout.splitlines() if line.startswith(prefix))
    )
    return evidence, Path(output_dir) / evidence["run_id"]


class SyntheticForecastTests(unittest.TestCase):
    def test_job_decodes_bufr_and_materializes_standardized_forecast_tracks(self):
        with tempfile.TemporaryDirectory() as output_dir:
            evidence, run_dir = run_forecast(output_dir)
            artifact = run_dir / evidence["track_csv"]
            self.assertEqual(evidence, json.loads((run_dir / "summary.json").read_text()))
            self.assertEqual(evidence["track_csv_sha256"], hashlib.sha256(artifact.read_bytes()).hexdigest())
            with artifact.open(newline="") as stream:
                rows = list(csv.DictReader(stream))

        self.assertEqual(evidence["fixture"], "synthetic-tc-bufr-v1")
        self.assertEqual(evidence["lead_hours"], [0, 12])
        self.assertEqual(evidence["record_count"], 4)
        self.assertEqual(len(rows), 4)
        self.assertEqual({row["track_id"] for row in rows}, {"SYNTHETIC"})
        self.assertEqual({row["storm_identifier"] for row in rows}, {"00X"})
        self.assertEqual(
            {(row["ensemble_member"], row["lead_time"]) for row in rows},
            {("1", "0"), ("1", "12"), ("2", "0"), ("2", "12")},
        )
        forecast = next(row for row in rows if row["ensemble_member"] == "1" and row["lead_time"] == "12")
        self.assertEqual(forecast["forecast_time"], "2000-01-01 00:00:00")
        self.assertEqual(forecast["valid_time"], "2000-01-01 12:00:00")
        self.assertAlmostEqual(float(forecast["pressure_hpa"]), 975.0)
        self.assertAlmostEqual(float(forecast["wind_speed_knots"]), 36.0 * 1.944)
        self.assertAlmostEqual(float(forecast["radius_34_knot_winds_ne_km"]), 60.0)
        polygon = wkt.loads(forecast["wind_field_polygon_34kt"])
        self.assertTrue(polygon.is_valid)
        self.assertTrue(polygon.contains(Point(float(forecast["longitude"]), float(forecast["latitude"]))))

    def test_independent_runs_preserve_identical_forecast_bytes(self):
        with tempfile.TemporaryDirectory() as output_dir:
            first, first_dir = run_forecast(output_dir)
            source = first_dir / "synthetic-tc-bufr-v1.bufr4"
            track = first_dir / first["track_csv"]
            original_source = source.read_bytes()
            original_track = track.read_bytes()

            second, second_dir = run_forecast(output_dir)

            self.assertNotEqual(first_dir, second_dir)
            self.assertEqual(source.read_bytes(), original_source)
            self.assertEqual(track.read_bytes(), original_track)
            self.assertEqual((second_dir / source.name).read_bytes(), original_source)
            self.assertEqual((second_dir / second["track_csv"]).read_bytes(), original_track)
