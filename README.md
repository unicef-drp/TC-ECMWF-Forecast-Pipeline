[![TC Forecast Pipeline](https://github.com/unicef-drp/TC-ECMWF-Forecast-Pipeline/actions/workflows/ecmwf-tc-pipline.yml/badge.svg?branch=main)](https://github.com/unicef-drp/TC-ECMWF-Forecast-Pipeline/actions/workflows/ecmwf-tc-pipline.yml)

# TC-ECMWF-Forecast-Pipeline: Data Pipeline Setup Guide

This repository contains the pipeline for processing ECMWF tropical cyclone, wind, and precipitation forecast data. The pipeline downloads, extracts, transforms, and loads TC forecast data into Snowflake for use by downstream applications. It also includes a fully separate, standalone GloFAS riverine discharge pipeline (see the dedicated section below).

## Related Repositories

- **[Ahead-of-the-Storm](https://github.com/unicef-drp/Ahead-of-the-Storm)**: Dash web application for visualizing hurricane impact forecasts
- **[Ahead-of-the-Storm-DATAPIPELINE](https://github.com/unicef-drp/Ahead-of-the-Storm-DATAPIPELINE)**: Data processing pipeline for processing storm, precipitation and river impact views

## Overview

The pipeline processes ECMWF ensemble tropical cyclone forecasts through the following steps:

1. **Download TC Data**: Downloads one combined BUFR4 file per forecast run (all storms, all 51 ensemble members) from ECMWF Open Data via the `ecmwf-opendata` client (`type="tf"`)
2. **Extract TC Data**: Parses BUFR Template 316082, filters to named storms, splits into per-storm CSVs
3. **Transform TC Data**: Standardises units, computes wind radii, creates WKT polygons for Snowflake
4. **Download Wind Data**: Downloads ensemble 10 m wind GRIB files (`u10`/`v10`) matching the TC forecast run time
4b. **Download Gust Data**: Downloads ensemble 10fg (maximum wind gust) GRIB files for the same run time and lead times as Step 4
5. **Process Wind Combination**: Creates wind threshold envelope polygons by combining TC tracks with wind forecast data
5b. **Extract Gust Envelopes**: Creates gust threshold envelope polygons from 10fg GRIB files (step 0 skipped: no accumulation period at T+0)
5c. **Compute Storm Surge** *(optional, `PROCESS_SURGE=true`)*: Computes coastal storm surge from the Step 4 wind with the CLIMADA bathtub method and writes one sparse Parquet table per storm with the maximum surge depth of each ensemble member for every flooded cell, uploaded to `surge/`. See [Storm Surge](#storm-surge-step-5c) below
6. **Download Gridded Parameters** *(optional)*: Downloads global GRIB files for `tp` (total precipitation) and `ro` (total runoff), converts each to a Zarr ZipStore, and uploads to a Snowflake internal stage. Runs regardless of whether named storms were found.
7. **Load to Snowflake** *(or keep locally)*: Loads processed data into Snowflake using a staging table → MERGE pattern, or skips the load entirely when `DATA_PIPELINE_DB=LOCAL`

> **No named storms**: If Step 2 finds no named storms, Steps 3 to 5 (wind) are skipped. Step 6 (precipitation) still runs when `PROCESS_MET=true`, then the pipeline exits cleanly.

### Output Data

| File | Table | Contents |
|------|-------|----------|
| `*_transformed.csv` | `TC_TRACKS` | One row per member × step, with wind radii and WKT polygons |
| `*_envelopes_individual.csv` | `TC_ENVELOPES_INDIVIDUAL` | Wind threshold polygon per member × step |
| `*_envelopes_combined.csv` | `TC_ENVELOPES_COMBINED` | Unioned polygon per member × threshold |
| `*_gust_envelopes_individual.csv` | `TC_GUST_ENVELOPES_INDIVIDUAL` | Gust threshold polygon per member × step (10fg, m/s thresholds) |
| `*_gust_envelopes_combined.csv` | `TC_GUST_ENVELOPES_COMBINED` | Unioned gust polygon per member × threshold |
| `*_surge.parquet` | none (file in `surge/` on Blob or the Snowflake stage) | Storm surge: maximum depth (m) over lead times, one row per flooded 15″ coastal cell, one column per member |
| `met_data/tp_*.zarr.zip` | `MET_FORECASTS` | One row per (forecast_time, param): `tp` total precipitation (global) |
| `met_data/ro_*.zarr.zip` | `MET_FORECASTS` | One row per (forecast_time, param): `ro` total runoff (land-only) |
| `glofas_data/river_*.zarr.zip` | `RIVER_FORECASTS` | One row per (forecast_time, param='dis24'): GloFAS riverine discharge, standalone pipeline, see below |
| `glofas/{date}/river_extent_rp{N}_bymask_*.parquet` | `RIVER_FORECASTS` | One row per (forecast_time, param='extent_bymask_rp{2,5,10,20,50,100}'), GloFAS x JRC v2.1 compact flood extent (one row per flooded pixel, one uint64 member bitmask per lead step), same table as raw discharge, see below |

### Offline synthetic forecast job

Use `Dockerfile.synthetic` for a manual, non-sending job. It generates a small
synthetic BUFR4 forecast and runs the same track extraction and transformation
as the live pipeline, including wind-radius conversion and WKT polygons. The
image has no ECMWF downloader, Snowflake loader, or credentials. It does not
validate live downloads, gridded wind/gust/MET processing, or Snowflake loading.
`DATA_PIPELINE_DB=LOCAL` on the live pipeline is not an offline mode.

From this repository root:

```bash
docker buildx build --platform linux/amd64 --load -f Dockerfile.synthetic -t forecast-synthetic .
docker run --rm --network none forecast-synthetic
```

The job prints a `FORECAST_SYNTHETIC_RESULT` JSON record with the produced CSV's
SHA-256, row count, ensemble members, lead hours, and polygon count. To retain
the BUFR, extracted and transformed CSVs, and `summary.json`, pass
`--output-dir` with an existing writable directory on a private volume. The
job creates one `synthetic-forecast-*` subdirectory per execution. Without a
volume the files are ephemeral; keep the job's console logs for run evidence.

`azure/job.synthetic.bicep` defines a manual Azure job for a verified,
digest-pinned release and a dedicated pull-only identity. It does not provision
the registry or grant start permissions. Job start requests can override the
template, so restrict start authority to trusted operators and verify each
execution. Compiling the template does not deploy or verify the job.

### Storm identity and provisional lineage

The extracted per-storm CSV and transformed track CSV retain three distinct
provider-facing fields:

- `storm_id`: the existing display/track value. It is the trimmed ECMWF
  `longStormName` when present, otherwise the raw ECMWF `stormIdentifier`.
  Transformation may continue to override this value as `track_id` from the
  filename.
- `storm_identifier`: the raw ECMWF BUFR `stormIdentifier`, retained without
  trimming, case conversion, or substitution by the storm name.
- `long_storm_name`: the ECMWF BUFR `longStormName`, trimmed and
  retained separately; it may be empty.

Normal non-verbose transformation does not log `storm_identifier`. The
extractor's verbose message-level identifier output is internal debugging only
and must not be treated as publication output.

`canonical_episode_key(basin=..., season=..., storm_identifier=...)` in
`ecmwf_tc_lineage.py` prepares, but does not persist or hash, the provisional
lineage tuple `(producer, basin, season, normalized_storm_identifier)`.
`producer` is fixed to `ecmwf-ifs-tc-track`; `basin` must be supplied explicitly
as `AL`, `EP`, or `CP`; and `season` must be supplied explicitly as an `int`
from 2000 through 9999, inclusive.
The identifier is normalized with Unicode NFKC, checked for control and
non-ASCII characters, trimmed, converted to ASCII uppercase, and required to
match `^[A-Z0-9]+(?:-[A-Z0-9]+)*$`. The tuple intentionally excludes storm
name and forecast time, so those mutable/run-specific values cannot alter the
candidate episode key.

This is identity-retention readiness only: no episode ID is generated and no
Snowflake schema stores these fields yet. Before operational activation,
ECMWF `stormIdentifier` stability across forecast runs and non-reuse across
storms/seasons must be validated with historical data and/or authoritative
provider evidence. Until that evidence exists, the tuple is provisional and
must not be treated as an operational episode identity.

## Prerequisites

1. **Python 3.11+** installed
2. **Virtual environment** activated (`.venv`)
3. **Environment variables** configured: start from `cp sample_env.txt .env`
4. **eccodes library** installed (required for BUFR file processing)
   - macOS: `brew install eccodes`

### Environment Setup

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt
```

### Required Environment Variables

#### Storage Backend

| Variable | Default | Description |
|----------|---------|-------------|
| `DATA_PIPELINE_DB` | `SNOWFLAKE` | `SNOWFLAKE`: push to Snowflake after processing; `BLOB`: upload track/envelope CSVs and met Zarr files to Azure Blob Storage instead (does not load `TC_TRACKS`/`TC_ENVELOPES_COMBINED` directly, but the GitHub Actions run syncs them in-process when Snowflake credentials are also configured; `MET_FORECASTS` pointer rows are written best-effort only if Snowflake credentials also happen to be configured); `LOCAL`: skip load, keep output files in `tc_data_transformed/` and `wind_extracted/` |

#### Azure Blob Storage Configuration (required when `DATA_PIPELINE_DB=BLOB`)

| Variable | Purpose |
|----------|---------|
| `ACCOUNT_URL` | Azure Storage account URL (e.g. `https://<account>.blob.core.windows.net`) |
| `SAS_TOKEN` | Shared Access Signature token for the container |
| `CONTAINER_NAME` | Blob container name, shared with the sibling DATAPIPELINE repo's own `ACCOUNT_URL`/`SAS_TOKEN`/`CONTAINER_NAME` |

#### Snowflake Configuration (required when `DATA_PIPELINE_DB=SNOWFLAKE`)

| Variable | Purpose |
|----------|---------|
| `SNOWFLAKE_ACCOUNT` | Snowflake account identifier |
| `SNOWFLAKE_USER` | Snowflake username |
| `SNOWFLAKE_PASSWORD` | Snowflake password |
| `SNOWFLAKE_WAREHOUSE` | Snowflake warehouse name |
| `SNOWFLAKE_DATABASE` | Snowflake database name |
| `SNOWFLAKE_SCHEMA` | Snowflake schema name |

#### Optional Pipeline Configuration

| Variable | Default | Description |
|----------|---------|-------------|
| `DOWNLOAD_DATE` | latest | Specific date to download (YYYYMMDD) |
| `RUN_TIME` | latest | Forecast run time: 00, 06, 12, or 18 |
| `DOWNLOAD_LIMIT` | 1 | Number of latest forecast runs to download |
| `NAMED_STORMS_ONLY` | true | Filter to named storms only (skips unnamed disturbances like "92W") |
| `PROCESS_WIND_DATA` | true | Enable wind envelope processing (Steps 4 to 5) |
| `PROCESS_GUST` | true | Enable gust envelope processing (Steps 4b/5b), independent of `PROCESS_WIND_DATA` |
| `PROCESS_MET` | true | Enable met parameter download and stage upload (Step 6) |
| `SNOWFLAKE_STAGE_NAME` | none | Snowflake internal stage for Zarr upload (**required when `PROCESS_MET=true` and `DATA_PIPELINE_DB=SNOWFLAKE`**) |
| `MET_DATA_DIR` | `met_data` | Local directory for met Zarr files |
| `CLEANUP_AFTER_LOAD` | true | Delete temporary files after successful load |
| `SKIP_EXISTING` | true | Skip already-processed files |

## Architecture

### Data Flow

```
ECMWF Open Data (ecmwf-opendata client, type="tf")
    ↓  one combined BUFR4 file per run (all storms, all 51 members)
ecmwf_tc_data_downloader.py      ← Step 1: download
    ↓
ecmwf_tc_data_extractor.py       ← Step 2: parse BUFR, filter named storms, split per-storm CSVs
    ↓ (if named storms found)
ecmwf_tc_data_transformer.py     ← Step 3: transform + WKT polygons

ECMWF Open Data (ecmwf-opendata client, type="pf"/"cf")
    ↓  ensemble 10m wind GRIB files (u10/v10)
ecmwf_wind_data_downloader.py    ← Step 4: download  (skipped if no named storms)
    ↓
ecmwf_tc_wind_combination.py     ← Step 5: wind threshold contours + union  (skipped if no named storms)

ECMWF Open Data (ecmwf-opendata client, type="pf"/"cf")
    ↓  ensemble 10fg (max wind gust) GRIB files
ecmwf_wind_data_downloader.py    ← Step 4b: download gust files  (skipped if no named storms)
    ↓
ecmwf_gust_envelope_extractor.py ← Step 5b: gust threshold contours + union  (skipped if no named storms)
                                             produces: *_gust_envelopes_individual.csv + *_gust_envelopes_combined.csv

ECMWF Open Data (ecmwf-opendata client, type="pf"/"cf")
    ↓  global GRIB files: tp (total precipitation) and ro (total runoff)
ecmwf_met_downloader.py  ← Step 6: download + convert to Zarr + PUT to Snowflake stage
                                     (always runs when PROCESS_MET=true, even with no named storms)
                                     produces: tp_YYYYMMDD_HH.zarr.zip + ro_YYYYMMDD_HH.zarr.zip

github_actions/snowflake_loader.py  ← Step 7: MERGE into Snowflake
```

### Core Files

| File | Purpose |
|------|---------|
| `pipeline_core.py` | Shared steps 1 to 6, `BasePipelineConfig`, `PipelineStats` |
| `ecmwf_met_downloader.py` | GRIB download (`tp`, `ro`), Zarr conversion, stage upload |
| `github_actions/main.py` | Sequential entry point: imports from `pipeline_core`, password auth |
| `snowflake/spcs_pipeline.py` | Concurrent entry point: ProcessPool/SPCS OAuth |
| `github_actions/snowflake_loader.py` | Snowflake loader for GitHub Actions (password auth) |
| `snowflake/snowflake_loader.py` | Snowflake loader for SPCS (OAuth + private key support) |
| `ecmwf_surge_envelope_extractor.py` | Step 5c: bathtub storm surge and the maximum-surge tables |
| `setup_surge_dem.py` | One-time build of the coastal elevation cache used by step 5c |

### Snowflake Loading

Uses a **staging table → MERGE** pattern:
1. Reads transformed CSVs into pandas DataFrames
2. Bulk-uploads to a temp staging table via `write_pandas`
3. Executes MERGE into the production table using a compound key to skip duplicates

**Wind field polygons** are stored as VARCHAR (WKT strings) in `TC_TRACKS`. `TRY_TO_GEOGRAPHY()` is applied during MERGE for `TC_ENVELOPES_INDIVIDUAL` and `TC_ENVELOPES_COMBINED`.

**Precipitation** is stored as Zarr ZipStore files in a Snowflake internal stage. `MET_FORECASTS` records one metadata row per `(FORECAST_TIME, PARAM)` pointing to the stage path. The Zarr is global (not per-storm), so there is no `TRACK_ID` in this table.

**`DATA_PIPELINE_DB=BLOB`** takes a different path entirely: track/envelope CSVs and met Zarr files are
uploaded straight to Azure Blob Storage instead of Snowflake, under `tracks/`, `envelopes/`, and `met/`
at the container root. `TC_TRACKS`/`TC_ENVELOPES_COMBINED`/`TC_ENVELOPES_INDIVIDUAL`/
`TC_GUST_ENVELOPES_COMBINED`/`TC_GUST_ENVELOPES_INDIVIDUAL` are not written directly by the Blob upload
itself, but `step7_load()` (`github_actions/main.py`) immediately syncs them afterward, in the same
run, via `load_tracks_envelopes_from_blob()` (`github_actions/blob_to_snowflake_loader.py`), which
reads back the exact files just uploaded and MERGEs them in through the same `load_csv_to_snowflake()`
the SNOWFLAKE branch uses. This needs real Snowflake credentials to be present alongside the Blob ones
(a legitimate mixed-mode deployment, the same requirement `MET_FORECASTS` below already has); without
them it's skipped with a logged warning rather than failing the run, relying instead on the Snowflake task `SYNC_TRACKS_ENVELOPES_TASK` as the periodic safety net, or the manual
`.github/workflows/sync-tracks-to-snowflake.yml` workflow (or a manual
`blob_to_snowflake_loader.py --tracks-envelopes --execute` run) to catch up later. The `MET_FORECASTS`
pointer row uses the identical best-effort pattern: if real Snowflake credentials also happen to be
configured it writes for real, otherwise it's skipped with a logged warning rather than failing the run.

## Running the Pipeline

### Local Development

```bash
# Interactive exploration via Jupyter notebook
jupyter notebook pipeline_demonstration.ipynb

# Full pipeline run (latest available forecast). .env must already be
# sourced into the shell first (see Quick Start below); this script does
# not load it itself.
set -a; source .env; set +a
python github_actions/main.py

# Specific date and run time
DOWNLOAD_DATE=20250929 RUN_TIME=12 python github_actions/main.py
```

### GitHub Actions Pipeline

**Runs automatically 4x daily** via a GitHub Actions `schedule` trigger (`03/09/15/21 UTC`, 1h20m after
each ECMWF EPS TC track release). Can also be triggered manually via `workflow_dispatch` with optional
inputs:
- `download_date` (optional): Specific date in YYYYMMDD format
- `run_time` (optional): Forecast run time (00, 06, 12, or 18)
- `cleanup` (optional): Clean up temporary files after load (default: true)

**Publication schedule**: ECMWF publishes TC forecasts at 00, 06, 12, 18 UTC. Data is typically available 4 to 9 hours after the model run time.

**Setup:** Configure GitHub Secrets with the six `SNOWFLAKE_*` variables plus `SNOWFLAKE_STAGE_NAME` for
`DATA_PIPELINE_DB=SNOWFLAKE`, or `ACCOUNT_URL`/`SAS_TOKEN`/`CONTAINER_NAME` for `DATA_PIPELINE_DB=BLOB`
(see `github_actions/README.md`).

#### Tracks/Envelopes Snowflake sync safety net (`sync-tracks-to-snowflake.yml`)

`DATA_PIPELINE_DB=BLOB` runs already sync `TC_TRACKS`/`TC_ENVELOPES_*` into Snowflake in-process (see
"Snowflake Loading" above), but that in-process sync is skipped or lost if that run has no Snowflake
credentials or fails partway through. `.github/workflows/sync-tracks-to-snowflake.yml` is a manual-only
backstop (`workflow_dispatch`); periodic catch-up is done by the serverless Snowflake task
`SYNC_TRACKS_ENVELOPES_TASK`. It runs `blob_to_snowflake_loader.py --tracks-envelopes --since-hours <N> --execute`,
bounded to blobs modified in the last `N` hours (not every file ever uploaded, to keep both
the re-download and re-MERGE cost proportional to one or two recent cycles instead of a whole season's
worth of history) and safe to overlap with the in-process sync or a prior run of itself: every load
goes through `load_csv_to_snowflake()`'s own MERGE semantics, which are idempotent for rows already
loaded. Needs the same `ACCOUNT_URL`/`SAS_TOKEN`/`CONTAINER_NAME` and `SNOWFLAKE_*` secrets as the main
pipeline workflow.

### Containerized (SPCS)

See `snowflake/README.md` for full SPCS deployment instructions including Docker build, registry push, and `EXECUTE JOB SERVICE` SQL.

## Troubleshooting

### "eccodes library not found"
Install eccodes: `brew install eccodes` (macOS) or `apt-get install libeccodes-dev` (Linux)

### "No BUFR files downloaded"
- Check ECMWF data availability for the specified date/time
- Verify network connectivity
- Ensure the forecast has been published (data is available 4 to 9 hours after the model run)

### "Snowflake connection error"
- Verify all `SNOWFLAKE_*` environment variables are set correctly
- Ensure the warehouse is running and credentials have proper permissions

### "Wind file not found"
- Ensure wind data download completed successfully for the correct run time
- Wind data downloads forecast hours 0 to at most 144h (storm-dependent), in 3-hour increments

### "SNOWFLAKE_STAGE_NAME is required"
- Set `SNOWFLAKE_STAGE_NAME` to your Snowflake internal stage name (e.g. `AOTS_ANALYSIS`)
- Required when `PROCESS_MET=true` and `DATA_PIPELINE_DB=SNOWFLAKE`

### Import errors
- Ensure you are in the virtual environment: `source .venv/bin/activate`
- Reinstall dependencies: `pip install -r requirements.txt`

## Data Storage

### Local (temporary)

| Directory | Contents |
|-----------|----------|
| `tc_data/` | Downloaded BUFR files and extracted per-storm CSVs |
| `tc_data_transformed/` | Transformed TC CSVs |
| `wind_data/` | Wind GRIB files |
| `wind_extracted/` | Envelope CSV files, wind/gust rasters, surge Parquet tables |
| `met_data/` | Precipitation Zarr ZipStore files |
| `glofas_data/` | GloFAS riverine discharge Zarr ZipStore files (standalone pipeline, see below) |

### Snowflake Tables

| Table | Contents |
|-------|----------|
| `TC_TRACKS` | Storm positions, wind speeds, pressure, wind radii |
| `TC_ENVELOPES_INDIVIDUAL` | Wind threshold polygons per forecast step |
| `TC_ENVELOPES_COMBINED` | Combined wind threshold polygons across all forecast steps |
| `TC_GUST_ENVELOPES_INDIVIDUAL` | Gust threshold polygons per forecast step (10fg, m/s) |
| `TC_GUST_ENVELOPES_COMBINED` | Combined gust threshold polygons across all forecast steps |
| `MET_FORECASTS` | Metadata: one row per (forecast_time, param) with Zarr stage path |
| `RIVER_FORECASTS` | Metadata: one row per (forecast_time, param) with stage path: `param='dis24'` for raw discharge, `param='extent_bymask_rp{2,5,10,20,50,100}'` (plus `IS_STANDIN`) for GloFAS x JRC compact flood extent |

## Storm Surge (Step 5c)

Step 5c adds coastal storm surge to the wind and gust outputs, from the same ECMWF 51-member
10 m wind already downloaded in Step 4. It is off by default (`PROCESS_SURGE=false`).

**Method.** CLIMADA Petals `TCSurgeBathtub` formulation, re-implemented with numpy so the
pipeline does not depend on CLIMADA at run time (equivalence with CLIMADA is checked by
`tests/test_surge_bathtub.py`):

* surge = 0.1023 × max(V − 26.8224, 0) + 1.8288 − elevation − 0.2 × distance to coast (km), V the 10 m wind in m/s (Xu 2010)
* only on coastal land 0–10 m high and within 50 km of the coast, where V ≥ 34 kt
* per member and per lead time, on a 15″ (~450 m) grid, then the maximum over lead times

**Output.** One sparse Parquet table per storm and forecast cycle, `<STORM>_<YYYYMMDDTHHZ>_surge.parquet`
(one file even for a storm crossing the antimeridian), uploaded to `surge/` on Blob Storage
(`DATA_PIPELINE_DB=BLOB`) or on the Snowflake stage (`DATA_PIPELINE_DB=SNOWFLAKE`); no Snowflake table. One row per
coastal cell that is flooded by at least one member, so the file stays small however large the storm area is:

* `cell_row`, `cell_col`: pixel row and column of the cell in the global elevation cache grid (EPSG:4326, 15″;
  `grid_transform`, `grid_height`, `grid_width` are in the file metadata), `longitude`, `latitude`: the cell centre
* `member_1` … `member_51` (float32): maximum surge depth above ground over all lead times, in m, for each ensemble
  member (1–50 perturbed, 51 control); 0 where that member does not flood the cell, an all-NaN column for a member
  without wind data
* cells that are not listed are not flooded by any member, or are not low-lying coastal land
* no threshold: the exposure step chooses its own (e.g. a 2 km tile counts as reached when any of its cells is)
* file metadata: `storm`, `forecast_time`, `lead_times_h`, `member_numbers`, `control_member`, `units`,
  `elevation_source`

**Elevation cache.** Built once by `setup_surge_dem.py` from DeltaDTM v1.1 (Deltares / TU Delft,
1″ coastal bare-earth terrain model, EGM2008, CC BY 4.0) and Natural Earth coastlines, then stored
under `surge/coastal_dem/v1/surge_coastal_dem.tif` on the Snowflake stage, on Blob Storage, or
locally, and read according to `SURGE_DEM_SOURCE`. The script downloads DeltaDTM itself from
[4TU.ResearchData](https://doi.org/10.4121/21997565) into `deltadtm/` (git-ignored): only the
continent archives covering the bbox (`North_America.zip`, 6.9 GB, for the Caribbean; ~36 GB for
the global run), reused on later runs, resumed if interrupted and checked against their md5.
No extra dependency is needed beyond `requirements.txt`.

```bash
python setup_surge_dem.py --deltadtm-dir deltadtm                       # global 56S-60N, Blob Storage (default)
python setup_surge_dem.py --deltadtm-dir deltadtm --upload snowflake    # global 56S-60N, Snowflake stage
python setup_surge_dem.py --deltadtm-dir deltadtm --bbox -79 17 -76 19 --local-only surge_dem   # one region, local
```

| Variable | Default | Description |
|---|---|---|
| `PROCESS_SURGE` | `false` | Run step 5c (also requires `PROCESS_WIND_DATA=true`) |
| `SURGE_DEM_SOURCE` | `DATA_PIPELINE_DB` | `snowflake`, `blob` or `local` |
| `SURGE_DEM_LOCAL_DIR` | `surge_dem` | Folder with `surge_coastal_dem.tif` when `SURGE_DEM_SOURCE=local` |

See `pipeline_demonstration_surge.ipynb` for a worked example (Hurricane Melissa, Jamaica, 28 Oct 2025).

**Method assessment notebooks** (`tests/surge_model_comparison/notebooks/`, not part of the pipeline): the
bathtub/GeoClaw comparison that selected the method (`01_surge_bathtub`, `02_surge_geoclaw`,
`03_surge_comparison`) and the sensitivity tests that selected DeltaDTM and kept the 0.25° wind
(`00_coastal_dem_gee`: DeltaDTM and GEM-15 download through Google Earth Engine, `01_surge_bathtub_v2`: bathtub
with SRTM, GEM-15 or DeltaDTM, `04_hres_wind_resolution`: ECMWF HRES wind at 25 km and 9 km). They read their
inputs from `data/` and write to `outputs/` in that folder, both git-ignored.

## GloFAS Riverine Discharge Pipeline (standalone)

A fully separate daily pipeline, **not** part of the TC forecast pipeline above.
GloFAS's own publication cadence (once per calendar day, driven by the 00Z IFS
ENS cycle) and its much longer full-global download time are why it runs as
its own independent job rather than a step inside the main pipeline.

- **Entry points:** `github_actions/glofas_pipeline.py` (own workflow,
  `.github/workflows/glofas.yml`) and `snowflake/glofas_spcs_pipeline.py` (SPCS,
  triggered separately from the main SPCS job)
- **CDS idle-wait-time cost fix (submit/process split):** each entry point
  runs as either `GLOFAS_MODE=submit` (fires the 2 real CDS requests, exits in
  seconds, saves the request IDs to `GLOFAS_CDS_REQUESTS`) or `GLOFAS_MODE=process`
  (default; resumes those requests, patient wait-then-download, or falls back to
  a fresh submit-and-block if nothing was saved). GHA schedules three crons: `0 15 * * *`
  (submit), `40 15 * * *` (process, `CDS_PROCESS_DELAY_MINUTES` later) and `0 19 * * *`
  (process retry later the same day).
  This avoids paying for compute sitting idle through CDS's ~12-40+ min queue wait,
  A deployment with one trigger, or no `GLOFAS_MODE` set, gets submit-and-block behavior.
- **Core module:** `glofas_downloader.py`, which downloads the GloFAS v4.0
  51-member ensemble discharge forecast via `cdsapi` (a different API from
  `ecmwf-opendata`), builds a sparse Zarr ZipStore filtered to cells that cross the
  RP2yr threshold, uploads to `@{stage}/glofas/{date}/river_{date}.zarr.zip`
- **Optional one-time setup:** `setup_glofas_thresholds.py`, which pre-populates the
  official RP threshold files the sparse filter depends on; run manually, not part of
  any recurring schedule. Without it, each file is fetched from ECMWF on first use and
  cached (required beforehand only for the fully offline `local` source)
- **Extent masking (enabled by default):** `glofas_extent_masking.py`, which combines the
  per-member exceedance of each RP threshold with [JRC's Global River Flood Hazard
  Maps v2.1](https://data.jrc.ec.europa.eu/), a static per-return-period flood-extent
  raster, to correct for GloFAS's 0.05° cell overstating exposure across a whole
  cell rather than just its real channel/floodplain footprint. Requires its own
  one-time cache first: `setup_jrc_extents.py`, fetches directly from JRC's own
  file server, run manually once (for a Blob source, copy its `--local-only` output to
  `<container>/glofas/jrc_extent_cache/v2_1/`). Toggle
  with `GLOFAS_EXTENT_ENABLED`. Writes one compact Parquet file per RP tier
  (`river_extent_rp{N}_bymask_<date>.parquet`: one row per flooded pixel, one uint64 member
  bitmask per lead step), uploaded to the same `@{stage}/glofas/{date}/` folder as the raw
  discharge Zarr. RP2 and RP5 reuse RP10's extent as stand-ins. A tier that fails to write or
  upload is skipped (no `RIVER_FORECASTS` pointer row) and the tier is retried on the next run
  (the GitHub Actions entry point exits non-zero; the SPCS entry point only logs the ERROR).
- **Why separate from the main pipeline:** GloFAS's ~11h publication latency
  doesn't align with the main pipeline's 4 daily run slots, and a full global
  fetch can take far longer than the main pipeline's other steps; bundling them
  would force one pipeline's schedule/timeout onto the other
- **Demo notebook:** `pipeline_demonstration_glofas.ipynb`: download, sparse Zarr
  inspection, and visualizations (raster maps, RP exceedance hotspot zoom, single-gauge
  ensemble hydrograph, plus a GloFAS x JRC extent-masking demo using a small
  Bangladesh-scale cache)

## Quick Start

```bash
# 1. Set up environment
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

# 2. Configure credentials
cp sample_env.txt .env
# Edit .env with real values, then load it into the shell: neither
# github_actions/main.py nor snowflake/spcs_pipeline.py auto-loads .env
# (no python-dotenv call anywhere in this repo), so a direct script run
# needs the file sourced first, not just edited:
set -a; source .env; set +a

# 3. Test locally
jupyter notebook pipeline_demonstration.ipynb

# 4. For automated pipeline: configure GitHub Secrets and trigger via Actions UI
```

## References

- [ecmwf-opendata Python client](https://pypi.org/project/ecmwf-opendata/)
- [ECMWF Open Data](https://www.ecmwf.int/en/forecasts/datasets/open-data)
- [ECMWF BUFR Format Documentation](https://confluence.ecmwf.int/display/ECC/BUFR+examples)
- [eccodes Library](https://pypi.org/project/eccodes/)
- [CDS/EWDS API (cdsapi)](https://pypi.org/project/cdsapi/): used by the standalone GloFAS pipeline
- [GloFAS: Global Flood Awareness System](https://global-flood.emergency.copernicus.eu/)
