"""Decode and transform built-in synthetic BUFR offline as evidence, not an impact input."""

import argparse
import csv
import hashlib
import json
from pathlib import Path
from tempfile import mkdtemp

from eccodes import codes_bufr_new_from_samples, codes_release, codes_set, codes_set_array, codes_write

from ecmwf_tc_data_extractor import extract_tc_data, filter_tc_data, save_per_storm_csvs
from ecmwf_tc_data_transformer import transform_tc_data


def _write_fixture(path: Path) -> None:
    # WMO BUFR template 316082: analysis plus one replicated forecast period.
    # Encode each member as a one-subset message in the same forecast file.
    with path.open("wb") as stream:
        for member in (1, 2):
            message = codes_bufr_new_from_samples("BUFR4")
            try:
                for key, value in {
                    "masterTablesVersionNumber": 41,
                    "bufrHeaderCentre": 98,
                    "observedData": 0,
                    "numberOfSubsets": 1,
                    "compressedData": 1,
                    "typicalYear": 2000,
                    "typicalMonth": 1,
                    "typicalDay": 1,
                    "typicalHour": 0,
                    "typicalMinute": 0,
                    "typicalSecond": 0,
                }.items():
                    codes_set(message, key, value)
                codes_set_array(message, "inputDelayedDescriptorReplicationFactor", [1])
                codes_set_array(message, "unexpandedDescriptors", [316082])
                for key, value in {
                    "year": 2000,
                    "month": 1,
                    "day": 1,
                    "hour": 0,
                    "minute": 0,
                    "stormIdentifier": "00X",
                    "longStormName": "SYNTHETIC",
                    "ensembleMemberNumber": member,
                    "#1#timePeriod": 12,
                    "#1#pressureReducedToMeanSeaLevel": 99000,
                    "#2#pressureReducedToMeanSeaLevel": 97500 + (member - 1) * 500,
                    "#1#windSpeedAt10M": 26,
                    "#2#windSpeedAt10M": 36 if member == 1 else 30,
                }.items():
                    codes_set(message, key, value)
                # Observed center, analysis center/wind, forecast center/wind.
                positions = ((1, 15, -45), (4, 15, -45), (3, 15.1, -45.1),
                             (1, 16, -46), (3, 16.1, -46.1))
                for rank, (significance, lat, lon) in enumerate(positions, 1):
                    codes_set(message, f"#{rank}#meteorologicalAttributeSignificance", significance)
                    codes_set(message, f"#{rank}#latitude", lat)
                    codes_set(message, f"#{rank}#longitude", lon)
                for rank, (threshold, radius) in enumerate(zip(
                    (18, 26, 33, 18, 26, 33), (40000, 30000, 0, 60000, 40000, 30000 if member == 1 else 0)
                ), 1):
                    codes_set(message, f"#{rank}#windSpeedThreshold", threshold)
                    for quadrant in range(4):
                        index = (rank - 1) * 4 + quadrant
                        codes_set(message, f"#{2 * index + 1}#bearingOrAzimuth", 90 * quadrant)
                        codes_set(message, f"#{2 * index + 2}#bearingOrAzimuth", 90 * (quadrant + 1))
                        codes_set(message, f"#{index + 1}#effectiveRadiusWithRespectToWindSpeedsAboveThreshold", radius)
                codes_set(message, "pack", 1)
                codes_write(message, stream)
            finally:
                codes_release(message)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, help="Existing output parent directory (default: system temp)")
    args = parser.parse_args()

    run_dir = Path(mkdtemp(prefix="synthetic-forecast-", dir=args.output_dir))
    source = run_dir / "synthetic-tc-bufr-v1.bufr4"
    _write_fixture(source)
    extracted = filter_tc_data(extract_tc_data(str(source), verbose=False))
    per_storm = save_per_storm_csvs(extracted, str(run_dir), source.name, verbose=False)
    if len(per_storm) != 1:
        raise RuntimeError(f"Expected one extracted synthetic storm, got {len(per_storm)}")

    result = transform_tc_data(per_storm[0], str(run_dir / "track"), verbose=False)
    if not result["success"] or not result["records"]:
        raise RuntimeError("Synthetic forecast transformation produced no track records")
    artifact = Path(result["csv_file"])
    with artifact.open(newline="", encoding="utf-8") as stream:
        rows = list(csv.DictReader(stream))
    with artifact.open("rb") as stream:
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
    evidence = {
        "fixture": source.stem,
        "run_id": run_dir.name,
        "track_csv": artifact.name,
        "track_csv_sha256": digest,
        "forecast_time": rows[0]["forecast_time"],
        "track_id": rows[0]["track_id"],
        "record_count": len(rows),
        "ensemble_members": sorted({int(row["ensemble_member"]) for row in rows}),
        "lead_hours": sorted({int(row["lead_time"]) for row in rows}),
        "max_wind_knots": round(max(float(row["wind_speed_knots"]) for row in rows), 3),
        "polygons_34kt": sum(bool(row["wind_field_polygon_34kt"]) for row in rows),
    }
    summary = json.dumps(evidence, sort_keys=True)
    (run_dir / "summary.json").write_text(summary + "\n", encoding="utf-8")
    print(f"FORECAST_SYNTHETIC_RESULT {summary}")


if __name__ == "__main__":
    main()
