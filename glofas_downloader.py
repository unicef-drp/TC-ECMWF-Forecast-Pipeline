#!/usr/bin/env python3
"""
GloFAS Riverine Discharge Downloader

Downloads the GloFAS v5.0 operational ensemble discharge forecast (51 members)
from the Copernicus Emergency Management Service Early Warning Data Store (EWDS),
converts to Zarr ZipStore, and uploads to the configured remote store (Blob or Snowflake stage).

Data source: `cdsapi` against `cems-glofas-forecast` on
  https://ewds.climate.copernicus.eu/api  (NOT ecmwf-opendata; GloFAS is a separate
  CEMS product, not part of ECMWF's Open Data dissemination).

Storage format:
  Zarr ZipStore (.zarr.zip): single file, chunked (1, 1, chunk_cells), float32, zstd.
  dims: (member=51, step=7, n_cells), with parallel cell_lat/cell_lon arrays (n_cells,)
  values: river discharge in the last 24h (m3/s), one value per day, not accumulated
          (unlike tp/ro; no period-difference math needed at read time).
  spatial: 60°S to 60°N (matches ecmwf_met_downloader.py's clip, for consistency across
           all "always-on, TC-independent" hazard layers).

Cadence, the key difference from tp/ro:
  GloFAS's operational medium-range product is driven only by the 00 UTC IFS ENS
  cycle and is published to CDS at most ONCE PER CALENDAR DAY (the `cems-glofas-
  forecast` CDS schema has no run-hour selector, only year/month/day). GloFAS runs on its own triggers (15:00, 15:40
  and 19:00 UTC); re-runs on the same calendar day (the 19:00 retry, manual
  dispatches) find the same-day file already cached and skip the download.
  The Zarr/stage cache key is therefore DATE-ONLY (no run_time component), unlike tp/ro's per-run key.

Publication lag: a given calendar day's GloFAS forecast is not always available
  immediately; this module falls back to the previous day if the current day's
  request fails, logging clearly which date was actually used.

Dtype note: float32, not float16 (unlike tp/ro). Global river discharge has a far
  larger dynamic range than precipitation-in-mm; tiny streams under 1 m3/s up to
  major rivers exceeding 100,000+ m3/s. float16's max representable value (65,504)
  risks silent overflow to inf for the world's largest rivers.
"""

import logging
import os
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta
from pathlib import Path
from typing import Dict, Optional, Union

import numpy as np
import xarray as xr
import zarr
import zarr.storage
from zarr.codecs import BloscCodec, BloscShuffle

logger = logging.getLogger(__name__)

# Spatial clip: matches ecmwf_met_downloader.py's LAT_MIN/LAT_MAX for consistency
# across all always-on, TC-independent hazard layers.
LAT_MIN = -60.0
LAT_MAX = 60.0
AREA = [LAT_MAX, -180.0, LAT_MIN, 180.0]  # N, W, S, E

# Daily-resolution lead times: 1-7 days. 168h (not 144h like tp/ro) to pad for
# GloFAS's once-daily cadence
LEADTIME_HOURS = ["24", "48", "72", "96", "120", "144", "168"]

DEFAULT_GLOFAS_DIR = 'glofas_data'
MAX_PUBLICATION_LAG_DAYS = 1  # how many days back to retry if today's forecast isn't published yet

# CDS submit/process split: submit_glofas_requests()
# fires the 2 real CDS requests (wait_until_complete=False) and returns immediately;
# resume_glofas_download() comes back later and waits-then-downloads.
CDS_PROCESS_DELAY_MINUTES = 40

# Threshold tier used to decide which cells are worth storing at all. RP
# thresholds are monotonic by construction (rl_2.0 < rl_5.0 < ... < rl_100.0),
# so a cell whose discharge exceeds any higher tier's threshold necessarily
# also exceeds this (lower) one on that same member/day
FILTER_RP = "2.0"

# Full set of RP tiers the extent-masking step (glofas_extent_masking.py)
# computes member exceedance for, combined with JRC's static extent maps.
# RP2/RP5 have no native JRC map (JRC only covers RP10 and up); they use
# RP10's own extent as a labeled upper-bound stand-in there; the probability
# threshold lookup itself still needs each tier's own rl_{RP}.nc.
EXTENT_RP_LEVELS = ["2.0", "5.0", "10.0", "20.0", "50.0", "100.0"]

# Everything GloFAS-related on the stage lives under glofas/. Forecast Zarrs at
# glofas/{date}/, thresholds at glofas/thresholds_cache/v5/. Must be kept in sync
# with STAGE_PREFIX in setup_glofas_thresholds.py, since there is no shared
# import between the two entry points.
THRESHOLD_STAGE_PREFIX = "glofas/thresholds_cache/v5"
# The default local cache uses the same relative path, so threshold files from another
# GloFAS version are not picked up from it.
THRESHOLD_LOCAL_SUBDIR = "thresholds_cache/v5"


# ---------------------------------------------------------------------------
# RP threshold loading (for sparse cell filtering, and for the extent-masking
# step's per-tier exceedance-probability lookups)
#
# IMPORTANT: this is the RP DISCHARGE threshold source only: "does this
# member's forecasted discharge exceed the X-year return period?" It has
# NOTHING to do with historical flood-EXTENT geometry (depth/inundation
# shape). That's a completely separate source: JRC's own file server
# (jeodpp.jrc.ec.europa.eu/ftp/jrc-opendata/CEMS-GLOFAS/flood_hazard/, see
# setup_jrc_extents.py).
#
# Data description / methodology:
#   https://confluence.ecmwf.int/spaces/CEMS/pages/242067380/Auxiliary+Data
#   ("GloFAS Flood Thresholds" section); describes the Gumbel-distribution/
#   L-moments fit against 1980-2025 annual maxima discharge from the GloFAS v5 reanalysis
#   that produces these threshold grids.
# ---------------------------------------------------------------------------

THRESHOLD_BASE_URL = "https://confluence.ecmwf.int/download/attachments/242067380"

# One static global auxiliary file (not per-RP, no RP suffix in the
# filename). Values are raw m^2 on disk. Used only for the below_min_basin
# flag (glofas_extent_masking.py)

# IMPORTANT: that flag is about JRC's
# flood-EXTENT map coverage, not GloFAS discharge/threshold confidence (both
# of which are dense, unrestricted, global products: every cell has a
# real RP threshold value down to ~28km^2 catchments). The
# 500km^2 cutoff is JRC's own minimum-catchment scope for its LISFLOOD-FP
# flood-extent simulation, a matching-availability gap, not a forecast one.
# https://confluence.ecmwf.int/spaces/CEMS/pages/340774762/CEMS-Flood+flood+inundation+maps
# The upstream-area grid is identical in GloFAS v4 and v5, so the file keeps its v4_0 name.
UPAREA_URL = f"{THRESHOLD_BASE_URL}/uparea_glofas_v4_0.nc"
UPAREA_STAGE_PATH = f"{THRESHOLD_STAGE_PREFIX}/uparea_glofas_v4_0.nc"


def _download_validated(url: str, dest_path: Path, required_var: str, timeout: int) -> None:
    """Stream a NetCDF auxiliary file to a temporary path, check that it opens and holds
    `required_var`, then move it to dest_path. A truncated file or an HTML error page
    raises here and never reaches the local cache or the remote cache."""
    import requests
    part_path = dest_path.with_name(dest_path.name + ".part")
    try:
        with requests.get(url, stream=True, timeout=timeout) as r:
            r.raise_for_status()
            with open(part_path, "wb") as f:
                for chunk in r.iter_content(chunk_size=1024 * 1024):
                    f.write(chunk)
        with xr.open_dataset(part_path) as ds:
            if required_var not in ds.variables:
                raise ValueError(f"{url} has no variable {required_var!r} (found {list(ds.variables)})")
        part_path.replace(dest_path)
    finally:
        part_path.unlink(missing_ok=True)


def _download_threshold_from_ecmwf(rp: str, dest_path: Path) -> None:
    """Direct HTTP download of one official RP threshold file. No CDS/Snowflake
    auth needed (plain confluence attachment). Self-healing fallback of last
    resort when neither a local cache, the Snowflake stage, nor Blob has the file yet."""
    fname = f"flood_threshold_glofas_v5_rl_{rp}.nc"
    url = f"{THRESHOLD_BASE_URL}/{fname}"
    logger.info(f"  RP{rp} threshold not cached anywhere, downloading directly from {url} ...")
    _download_validated(url, dest_path, f"rl_{rp}", timeout=300)


def _fetch_threshold_file(threshold_source: str, threshold_local_dir: Union[str, Path],
                           snowflake_conn=None, snowflake_stage_name: Optional[str] = None,
                           cache_dir: Optional[Path] = None, rp: str = FILTER_RP,
                           blob_account_url: Optional[str] = None, blob_sas_token: Optional[str] = None,
                           blob_container: Optional[str] = None) -> Path:
    """
    Return a local path to one cached RP threshold file (rp, e.g. "2.0", "10.0").

    threshold_source='snowflake': local runtime cache -> Snowflake stage GET ->
      (miss) download directly from ECMWF, save locally AND PUT to the stage so
      future runs (this or other containers) hit the now-populated stage cache.
    threshold_source='blob': same self-healing shape as 'snowflake', against
      the shared Blob container instead, no Snowflake connection needed or
      used at any point in this branch.
    threshold_source='local': threshold_local_dir -> (miss, if a Snowflake
      connection happens to be available) stage GET -> (miss or no connection)
      download directly from ECMWF, save to threshold_local_dir only (no stage
      push; 'local' means prefer to keep this run's data local).
    """
    fname = f"rl_{rp}.nc"

    if threshold_source == "local":
        local_dir = Path(threshold_local_dir)
        local_path = local_dir / fname
        if local_path.exists():
            return local_path

        if snowflake_conn and snowflake_stage_name:
            local_dir.mkdir(parents=True, exist_ok=True)
            if _try_stage_get(snowflake_stage_name, fname, local_dir, snowflake_conn):
                return local_path

        # Blob check, same opportunistic-cache purpose as the Snowflake-stage check
        # above. GLOFAS_THRESHOLD_SOURCE=local is documented as independently
        # overridable from DATA_PIPELINE_DB (a legitimate mixed-mode config), and
        # run_glofas_pipeline()/run_glofas_extent_pipeline() always forward the
        # blob_* params regardless of threshold_source's own value, so a real
        # DATA_PIPELINE_DB=BLOB deployment can reach this branch with Blob
        # credentials populated. Without this check, a local-cache miss (e.g.
        # after a container restart on ephemeral storage) would skip an
        # already-populated Blob cache and re-download from ECMWF every time.
        if blob_account_url and blob_sas_token and blob_container:
            local_dir.mkdir(parents=True, exist_ok=True)
            blob_path = f'{THRESHOLD_STAGE_PREFIX}/{fname}'
            if download_from_blob(blob_account_url, blob_sas_token, blob_container, blob_path, local_path):
                return local_path

        local_dir.mkdir(parents=True, exist_ok=True)
        _download_threshold_from_ecmwf(rp, local_path)
        return local_path

    if threshold_source == "snowflake":
        if not snowflake_conn or not snowflake_stage_name:
            raise ValueError("snowflake_conn and snowflake_stage_name required for "
                              "GLOFAS_THRESHOLD_SOURCE=snowflake")
        cache_dir = Path(cache_dir) if cache_dir else Path(DEFAULT_GLOFAS_DIR) / THRESHOLD_LOCAL_SUBDIR
        cache_dir.mkdir(parents=True, exist_ok=True)
        local_path = cache_dir / fname
        if local_path.exists():
            return local_path

        if _try_stage_get(snowflake_stage_name, fname, cache_dir, snowflake_conn):
            return local_path

        # Self-healing: not cached anywhere: fetch directly and populate the
        # stage so future runs (this container or any other) hit the cache.
        _download_threshold_from_ecmwf(rp, local_path)
        stage_path = f'{THRESHOLD_STAGE_PREFIX}/{fname}'
        upload_to_snowflake_stage(local_path, snowflake_stage_name, stage_path, snowflake_conn)
        return local_path

    if threshold_source == "blob":
        if not blob_account_url or not blob_sas_token or not blob_container:
            raise ValueError("blob_account_url, blob_sas_token, and blob_container required for "
                              "GLOFAS_THRESHOLD_SOURCE=blob")
        cache_dir = Path(cache_dir) if cache_dir else Path(DEFAULT_GLOFAS_DIR) / THRESHOLD_LOCAL_SUBDIR
        cache_dir.mkdir(parents=True, exist_ok=True)
        local_path = cache_dir / fname
        if local_path.exists():
            return local_path

        blob_path = f'{THRESHOLD_STAGE_PREFIX}/{fname}'
        if download_from_blob(blob_account_url, blob_sas_token, blob_container, blob_path, local_path):
            return local_path

        # Self-healing: not cached anywhere: fetch directly and populate Blob
        # so future runs (this container or any other) hit the cache.
        _download_threshold_from_ecmwf(rp, local_path)
        upload_to_blob(local_path, blob_account_url, blob_sas_token, blob_container, blob_path)
        return local_path

    raise ValueError(f"Unknown threshold_source: {threshold_source!r} (must be 'local', 'snowflake', or 'blob')")


def _fetch_uparea_file(threshold_source: str, threshold_local_dir: Union[str, Path],
                        snowflake_conn=None, snowflake_stage_name: Optional[str] = None,
                        cache_dir: Optional[Path] = None,
                        blob_account_url: Optional[str] = None, blob_sas_token: Optional[str] = None,
                        blob_container: Optional[str] = None) -> Path:
    """Same self-healing cascade as _fetch_threshold_file, for the single static
    uparea auxiliary file (not per-RP) instead of a threshold grid."""
    fname = "uparea_glofas_v4_0.nc"

    if threshold_source == "local":
        local_dir = Path(threshold_local_dir)
        local_path = local_dir / fname
        if local_path.exists():
            return local_path
        if snowflake_conn and snowflake_stage_name:
            local_dir.mkdir(parents=True, exist_ok=True)
            if _try_stage_get(snowflake_stage_name, fname, local_dir, snowflake_conn):
                return local_path
        # Blob check, same purpose as _fetch_threshold_file()'s own 'local' branch;
        # see that function's comment for the full rationale.
        if blob_account_url and blob_sas_token and blob_container:
            local_dir.mkdir(parents=True, exist_ok=True)
            if download_from_blob(blob_account_url, blob_sas_token, blob_container,
                                   UPAREA_STAGE_PATH, local_path):
                return local_path
        local_dir.mkdir(parents=True, exist_ok=True)
        _download_uparea_from_ecmwf(local_path)
        return local_path

    if threshold_source == "snowflake":
        if not snowflake_conn or not snowflake_stage_name:
            raise ValueError("snowflake_conn and snowflake_stage_name required for "
                              "GLOFAS_THRESHOLD_SOURCE=snowflake")
        cache_dir = Path(cache_dir) if cache_dir else Path(DEFAULT_GLOFAS_DIR) / THRESHOLD_LOCAL_SUBDIR
        cache_dir.mkdir(parents=True, exist_ok=True)
        local_path = cache_dir / fname
        if local_path.exists():
            return local_path
        if _try_stage_get(snowflake_stage_name, fname, cache_dir, snowflake_conn):
            return local_path
        _download_uparea_from_ecmwf(local_path)
        upload_to_snowflake_stage(local_path, snowflake_stage_name, UPAREA_STAGE_PATH, snowflake_conn)
        return local_path

    if threshold_source == "blob":
        if not blob_account_url or not blob_sas_token or not blob_container:
            raise ValueError("blob_account_url, blob_sas_token, and blob_container required for "
                              "GLOFAS_THRESHOLD_SOURCE=blob")
        cache_dir = Path(cache_dir) if cache_dir else Path(DEFAULT_GLOFAS_DIR) / THRESHOLD_LOCAL_SUBDIR
        cache_dir.mkdir(parents=True, exist_ok=True)
        local_path = cache_dir / fname
        if local_path.exists():
            return local_path
        if download_from_blob(blob_account_url, blob_sas_token, blob_container, UPAREA_STAGE_PATH, local_path):
            return local_path
        _download_uparea_from_ecmwf(local_path)
        upload_to_blob(local_path, blob_account_url, blob_sas_token, blob_container, UPAREA_STAGE_PATH)
        return local_path

    raise ValueError(f"Unknown threshold_source: {threshold_source!r} (must be 'local', 'snowflake', or 'blob')")


def _download_uparea_from_ecmwf(dest_path: Path) -> None:
    logger.info(f"  uparea not cached anywhere, downloading directly from {UPAREA_URL} ...")
    _download_validated(UPAREA_URL, dest_path, "uparea", timeout=600)


def _try_stage_get(stage_name: str, fname: str, dest_dir: Path, conn) -> bool:
    """Best-effort GET of a threshold file from the Snowflake stage. Returns False
    (not raises) on any failure (missing file, no permissions, network issue),
    so the caller can fall through to the direct-ECMWF-download tier."""
    local_path = dest_dir / fname
    try:
        cursor = conn.cursor()
        try:
            cursor.execute(
                f"GET @{stage_name}/{THRESHOLD_STAGE_PREFIX}/{fname} "
                f"'file://{dest_dir.resolve().as_posix()}'"
            )
        finally:
            cursor.close()
    except Exception as e:
        logger.info(f"  Stage GET for {fname} failed or file not present: {e}")
        return False
    return local_path.exists()


def _load_rp2_grid(lats: np.ndarray, lons: np.ndarray, threshold_path: Path) -> np.ndarray:
    """
    Load the RP2 threshold, clipped to the forecast's exact lat/lon bounds.

    Official files use lat/lon coord names (descending lat), different from the
    forecast's own latitude/longitude, and cover the full GloFAS domain, wider than
    our 60S-60N clip, hence the .sel() slice. Non-positive values (no river/ocean
    cells, per GloFAS convention) become NaN so they never count as "exceeded."
    """
    official = xr.open_dataset(threshold_path)
    try:
        # Epsilon pad: the official file's coordinate values carry floating-point
        # noise (e.g. 72.52499999999998 vs the forecast's 72.525), so an exact-bound
        # slice can silently drop the first/last row or column. Padding by well under
        # half a grid cell (0.05deg native resolution) avoids that without risking
        # pulling in a neighboring cell.
        eps = 1e-3
        clipped = official.sel(lat=slice(float(lats.max()) + eps, float(lats.min()) - eps),
                                lon=slice(float(lons.min()) - eps, float(lons.max()) + eps))
        thr = clipped[f"rl_{FILTER_RP}"].values
        if thr.shape != (len(lats), len(lons)):
            raise ValueError(
                f"RP2 threshold grid shape {thr.shape} does not match forecast grid "
                f"({len(lats)}, {len(lons)}). Check for a resolution/version mismatch"
            )
        return np.where(thr > 0, thr, np.nan)
    finally:
        official.close()


def _nearest_grid_value(cell_lat: np.ndarray, cell_lon: np.ndarray, data: np.ndarray,
                         lat_coord: np.ndarray, lon_coord: np.ndarray) -> np.ndarray:
    """
    Vectorized nearest-neighbor lookup against a REGULAR lat/lon grid via
    direct index arithmetic. Both lat_coord/lon_coord must be evenly spaced
    (true for GloFAS's official threshold and uparea files).
    """
    lat_step = lat_coord[1] - lat_coord[0]
    lon_step = lon_coord[1] - lon_coord[0]
    row = np.clip(np.round((cell_lat - lat_coord[0]) / lat_step).astype(int), 0, len(lat_coord) - 1)
    col = np.clip(np.round((cell_lon - lon_coord[0]) / lon_step).astype(int), 0, len(lon_coord) - 1)
    return data[row, col]


def _load_uparea_values(cell_lat: np.ndarray, cell_lon: np.ndarray, uparea_path: Path) -> np.ndarray:
    """
    Point lookup (not a dense-grid slice, unlike _load_rp2_grid). cell_lat/
    cell_lon are the already-sparse post-RP2-filter cell coordinates, an
    arbitrary scatter of points, not a rectangular grid. Vectorized via
    _nearest_grid_value (direct index arithmetic, not xarray's slow
    multi-point .sel(method="nearest").

    Raw file units are m^2.

    Returns NaN for any cell that lands on a genuinely nodata pixel (uparea<=0).
    """
    official = xr.open_dataset(uparea_path)
    try:
        raw_m2 = _nearest_grid_value(cell_lat, cell_lon, official["uparea"].values,
                                      official["latitude"].values, official["longitude"].values)
        km2 = raw_m2.astype(np.float64) / 1e6
        return np.where(raw_m2 > 0, km2, np.nan)
    finally:
        official.close()


# ---------------------------------------------------------------------------
# Download helpers
# ---------------------------------------------------------------------------

def _retrieve_glofas(client, forecast_date: datetime, product_type: str, target: Path) -> None:
    """One CDS request for cems-glofas-forecast. product_type is 'ensemble_perturbed_forecasts'
    (50 members) or 'control_forecast' (1 member). Shares its request body with
    submit_glofas_requests() via _glofas_request_dict() (defined further below) so the
    two paths can never drift apart."""
    client.retrieve(
        "cems-glofas-forecast",
        _glofas_request_dict(forecast_date, product_type),
        str(target),
    )


def _download_for_date(client, forecast_date: datetime, raw_dir: Path) -> Optional[Dict[str, Path]]:
    """Attempt to download both products for one calendar date. Returns None (not raises)
    if GloFAS hasn't published that date yet, so the caller can fall back a day.

    Submits both CDS requests concurrently: client.retrieve() blocks on the full
    submit -> queue-wait -> download cycle, and the two requests' queue waits are
    independent of each other, so running them sequentially means the ensemble
    request's queue wait (often the bulk of the total time, given it's the larger
    of the two) fully elapses before the control request is even submitted.
    Concurrent submission lets both queue waits overlap instead of stack."""
    date_str = forecast_date.strftime("%Y%m%d")
    ens_path = raw_dir / f"glofas_ens_{date_str}.nc"
    ctrl_path = raw_dir / f"glofas_ctrl_{date_str}.nc"

    jobs = []
    if not ens_path.exists():
        jobs.append(("ensemble_perturbed_forecasts", ens_path))
    if not ctrl_path.exists():
        jobs.append(("control_forecast", ctrl_path))

    try:
        if jobs:
            with ThreadPoolExecutor(max_workers=len(jobs)) as executor:
                futures = {
                    executor.submit(_retrieve_glofas, client, forecast_date, product_type, target): target
                    for product_type, target in jobs
                }
                for future in as_completed(futures):
                    future.result()  # re-raises here if that request failed
        return {"ens": ens_path, "ctrl": ctrl_path}
    except Exception as e:
        logger.warning(f"  GloFAS not available for {date_str}: {e}")
        ens_path.unlink(missing_ok=True)
        ctrl_path.unlink(missing_ok=True)
        return None


def download_with_fallback(forecast_date: datetime, raw_dir: Path,
                            max_lag_days: int = MAX_PUBLICATION_LAG_DAYS) -> Optional[Dict]:
    """
    Try forecast_date first; if GloFAS hasn't published it yet, fall back to
    earlier days up to max_lag_days. Returns {'paths': {...}, 'actual_date': datetime}
    or None if nothing was available within the lag window.
    """
    import cdsapi
    # Prefer explicit env vars (SPCS/GHA has no ~/.cdsapirc dotfile mounted) over the
    # default ~/.cdsapirc-file discovery (local dev). cdsapi.Client(url=None, key=None)
    # falls back to the dotfile automatically when both are None.
    client = cdsapi.Client(url=os.getenv('CDSAPI_URL'), key=os.getenv('CDSAPI_KEY'))

    for lag in range(max_lag_days + 1):
        candidate = forecast_date - timedelta(days=lag)
        if lag > 0:
            logger.info(f"  Falling back to {candidate.strftime('%Y-%m-%d')} "
                        f"(requested date not yet published)")
        paths = _download_for_date(client, candidate, raw_dir)
        if paths is not None:
            return {"paths": paths, "actual_date": candidate}

    logger.error(f"  GloFAS unavailable for {forecast_date.strftime('%Y-%m-%d')} "
                 f"and {max_lag_days} day(s) prior, skipping")
    return None


# ---------------------------------------------------------------------------
# Submit/resume split: lets a cheap, short-lived step fire the 2 real CDS
# requests without paying for compute during the queue wait, and a separate,
# later step come back to collect the result. See CDS_PROCESS_DELAY_MINUTES.
# ---------------------------------------------------------------------------

def _glofas_request_dict(forecast_date: datetime, product_type: str) -> Dict:
    """The exact request body _retrieve_glofas() already sends, factored out so
    submit_glofas_requests() can build the identical request without waiting."""
    return {
        "system_version": "version_5_0",
        "forcing": "ecmwf_ifs",
        "product_type": product_type,
        "timespan": "time_mean",
        "variable": "average_river_discharge_in_the_last_24_hours",
        "year": forecast_date.strftime("%Y"),
        "month": forecast_date.strftime("%m"),
        "day": forecast_date.strftime("%d"),
        "leadtime_hour": LEADTIME_HOURS,
        "data_format": "netcdf",
        "download_format": "unarchived",
        "area": AREA,
    }


def submit_glofas_requests(forecast_date: datetime,
                            max_lag_days: int = MAX_PUBLICATION_LAG_DAYS) -> Optional[Dict]:
    """
    Submit-only: fires both real CDS requests (ensemble_perturbed_forecasts,
    control_forecast) via cdsapi.Client(wait_until_complete=False), which returns
    immediately after the initial POST instead of blocking through the queue wait.

    IMPORTANT: Real observed status values are "accepted" -> "running" ->
    "successful" (NOT "queued"/"completed" as cdsapi.api.Client._api() assumes),
    and the real polling endpoint is /retrieve/v1/jobs/{id} (NOT /tasks/{id}).
    See resume_glofas_download() for how this is actually resumed correctly.
    """
    import cdsapi
    client = cdsapi.Client(url=os.getenv('CDSAPI_URL'), key=os.getenv('CDSAPI_KEY'),
                           wait_until_complete=False)

    for lag in range(max_lag_days + 1):
        candidate = forecast_date - timedelta(days=lag)
        if lag > 0:
            logger.info(f"  Falling back to {candidate.strftime('%Y-%m-%d')} "
                        f"(requested date not yet published)")
        request_ids = {}
        remotes = {}
        try:
            for product_type in ("ensemble_perturbed_forecasts", "control_forecast"):
                remote = client.retrieve("cems-glofas-forecast",
                                         _glofas_request_dict(candidate, product_type))
                request_ids[product_type] = remote.request_id
                remotes[product_type] = remote
                logger.info(f"  Submitted {product_type} for {candidate.strftime('%Y%m%d')}: "
                            f"request_id={remote.request_id}")
            return {"actual_date": candidate, "requests": request_ids}
        except Exception as e:
            logger.warning(f"  GloFAS not available for {candidate.strftime('%Y%m%d')}: {e}")
            if remotes:
                logger.error(f"  {len(remotes)} CDS request(s) already submitted for "
                             f"{candidate.strftime('%Y%m%d')} before this failure "
                             f"({list(request_ids.values())}), cancelling to avoid leaking "
                             f"running jobs")
                for product_type, remote in remotes.items():
                    try:
                        remote.delete()
                    except Exception as cancel_err:
                        logger.error(f"  Failed to cancel orphaned {product_type} request "
                                     f"{remote.request_id}: {cancel_err}. It will keep running "
                                     f"server-side, unreferenced, until it expires on its own")
            continue

    logger.error(f"  GloFAS unavailable for {forecast_date.strftime('%Y-%m-%d')} "
                 f"and {max_lag_days} day(s) prior, skipping submit")
    return None


def resume_glofas_download(requests: Dict[str, str], actual_date: datetime,
                            raw_dir: Path) -> Optional[Dict[str, Path]]:
    """
    Given request_id strings from a prior submit_glofas_requests() call, wait for
    each CDS request to complete and download it.

    Concurrent across both products (same reasoning as _download_for_date(): don't
    let one request's remaining wait fully elapse before even checking the other).
    Returns {'ens': path, 'ctrl': path} or None on failure (mirrors _download_for_date()).
    """
    import cdsapi
    try:
        client = cdsapi.Client(url=os.getenv('CDSAPI_URL'), key=os.getenv('CDSAPI_KEY'),
                               wait_until_complete=False)
        if not hasattr(client, 'client'):
            raise RuntimeError(
                f"resume_glofas_download() requires cdsapi.Client(...) to resolve to a "
                f"LegacyClient (needs a token-format CDSAPI_KEY, not the legacy "
                f"'UID:APIKEY' format), got {type(client).__name__} instead, which has "
                f"no .client attribute for get_remote(). Fix CDSAPI_KEY's format; this is "
                f"a configuration problem, not a transient CDS unavailability."
            )
    except RuntimeError:
        raise  # already the right type/message for the caller's own catch, propagate as-is
    except Exception as e:
        # cdsapi.Client(...) construction itself can raise other exception
        # types depending on how CDSAPI_URL/CDSAPI_KEY are malformed or
        # missing (a bare Exception when both are unset and no usable
        # ~/.cdsapirc exists; an AssertionError for a legacy-format key with
        # the wrong number of ':'-separated parts), normalized to
        # RuntimeError here so download_glofas_forecast()'s existing
        # `except RuntimeError` (the intended "config problem, fall back to
        # a fresh submit" path) actually catches it, instead of an
        # unhandled traceback crashing the whole run.
        raise RuntimeError(
            f"resume_glofas_download() could not construct a CDS API client "
            f"(CDSAPI_URL/CDSAPI_KEY likely missing or malformed): {type(e).__name__}: {e}"
        ) from e

    date_str = actual_date.strftime("%Y%m%d")
    targets = {
        "ensemble_perturbed_forecasts": raw_dir / f"glofas_ens_{date_str}.nc",
        "control_forecast": raw_dir / f"glofas_ctrl_{date_str}.nc",
    }

    def _wait_and_download(product_type: str, request_id: str, target: Path) -> Path:
        if target.exists():
            return target
        remote = client.client.get_remote(request_id)
        remote.download(str(target))  # blocks internally until "successful", then downloads
        return target

    try:
        with ThreadPoolExecutor(max_workers=len(requests)) as executor:
            futures = {
                executor.submit(_wait_and_download, product_type, request_id, targets[product_type]): product_type
                for product_type, request_id in requests.items()
            }
            errors = []
            for future in as_completed(futures):
                product_type = futures[future]
                try:
                    future.result()
                except Exception as e:
                    errors.append((product_type, e))
            if errors:
                for product_type, e in errors:
                    logger.warning(f"  {product_type} failed while resuming: {e}")
                raise RuntimeError(f"{len(errors)} of {len(requests)} product(s) failed to "
                                   f"resume: {[p for p, _ in errors]}")
        return {"ens": targets["ensemble_perturbed_forecasts"], "ctrl": targets["control_forecast"]}
    except Exception as e:
        logger.warning(f"  Resuming GloFAS download failed for {date_str}: {e}")
        for target in targets.values():
            target.unlink(missing_ok=True)
        return None


# ---------------------------------------------------------------------------
# Zarr ZipStore builder
# ---------------------------------------------------------------------------

def build_zarr_zipstore(paths: Dict[str, Path], actual_date: datetime, output_dir: Path,
                         threshold_path: Path, uparea_path: Optional[Path] = None) -> Path:
    """
    Build a Zarr ZipStore from the ensemble + control NetCDFs, keeping only cells
    where at least one member on at least one day exceeds the RP2 threshold.

    data array:  shape (member=51, step=7, n_cells), sparse, filtered
    cell_lat/cell_lon: shape (n_cells,): coordinates of each kept cell
    cell_uparea_km2: shape (n_cells,): GloFAS's own official upstream drainage
      area per cell (only populated if uparea_path is given); a non-destructive
      tag, not a filter)
    dtype:  float32
    comp:   Blosc/zstd-3/bitshuffle

    Cache key is DATE-ONLY (no run_time), matching GloFAS's once-daily cadence.
    Returns path to the .zarr.zip file.
    """
    date_str = actual_date.strftime("%Y%m%d")
    # Nested under a {date}/ subfolder (not flat in output_dir) so local storage
    # mirrors the Snowflake stage's own glofas/{date}/... layout exactly.
    # The compact extent Parquet files (glofas_extent_masking.py) land in this same
    # per-date folder, not a separate "extent/" subdirectory.
    zip_path = output_dir / date_str / f"river_{date_str}.zarr.zip"

    if zip_path.exists():
        logger.info(f"  {zip_path.name} already exists, skipping build")
        return zip_path

    logger.info(f"  Building Zarr for GloFAS discharge ({len(LEADTIME_HOURS)} steps x 51 members) ...")

    ens = None
    ctrl = None
    try:
        ens = xr.open_dataset(paths["ens"])
        ctrl = xr.open_dataset(paths["ctrl"])
        lats = ens.latitude.values
        lons = ens.longitude.values
        pf_numbers = [int(n) for n in ens.number.values]

        if not np.allclose(ctrl.latitude.values, lats, atol=1e-4) or \
           not np.allclose(ctrl.longitude.values, lons, atol=1e-4):
            raise ValueError("Control forecast grid does not match ensemble grid")

        n_pf = len(pf_numbers)
        n_steps = len(LEADTIME_HOURS)
        n_lat, n_lon = len(lats), len(lons)
        n_members = n_pf + 1
        n_cells_total = n_lat * n_lon

        # Process in latitude bands instead of materializing the whole (51, 7, 2400,
        # 7200) dense array at once. The raw NetCDF variable is avg_dis, and even
        # when held as float32, the full dense global array alone is ~23GB
        # but only ~2-3% of cells ever survive the RP2 filter (see n_cells_kept/
        # n_cells_total below), so holding the full dense grid in memory at all is
        # wasteful by ~40x.

        rp2 = _load_rp2_grid(lats, lons, threshold_path)
        LAT_CHUNK = 200
        if pf_numbers != list(range(1, 51)):
            raise ValueError(f"Expected perturbed members numbered 1..50, got {pf_numbers}")
        for name, ds in (("ensemble", ens), ("control", ctrl)):
            lead_h = [int(v / np.timedelta64(1, "h")) for v in ds["forecast_period"].values]
            if lead_h != [int(h) for h in LEADTIME_HOURS]:
                raise ValueError(f"{name} lead times {lead_h} do not match {LEADTIME_HOURS}")
        ens_da = ens["avg_dis"].squeeze("forecast_reference_time").transpose(
            "number", "forecast_period", "latitude", "longitude")
        ctrl_da = ctrl["avg_dis"].squeeze("forecast_reference_time").transpose(
            "forecast_period", "latitude", "longitude")

        sparse_parts, cell_lat_parts, cell_lon_parts = [], [], []
        running_max = -np.inf

        for lat_start in range(0, n_lat, LAT_CHUNK):
            lat_end = min(lat_start + LAT_CHUNK, n_lat)
            band_rows = lat_end - lat_start

            # member index 0-49 = ECMWF members 1-50 (pf); index 50 = control.
            # Matches TC_TRACKS.ENSEMBLE_MEMBER / wind pipeline convention (51 = control).
            band = np.empty((n_members, n_steps, band_rows, n_lon), dtype=np.float32)
            band[:n_pf] = ens_da.isel(latitude=slice(lat_start, lat_end)).values
            band[n_pf] = ctrl_da.isel(latitude=slice(lat_start, lat_end)).values
            running_max = max(running_max, float(np.nanmax(band)))

            rp2_band = rp2[lat_start:lat_end]
            finite = np.isfinite(band) & np.isfinite(rp2_band)[np.newaxis, np.newaxis, :, :]
            exceed = (band > rp2_band[np.newaxis, np.newaxis, :, :]) & finite
            any_exceed_band = exceed.any(axis=(0, 1))  # (band_rows, lon)
            local_lat_idx, local_lon_idx = np.nonzero(any_exceed_band)
            if len(local_lat_idx) == 0:
                continue

            sparse_parts.append(band[:, :, local_lat_idx, local_lon_idx])  # (member, step, n_local)
            cell_lat_parts.append(lats[lat_start:lat_end][local_lat_idx])
            cell_lon_parts.append(lons[local_lon_idx])

        sparse_data = (np.concatenate(sparse_parts, axis=2) if sparse_parts
                       else np.empty((n_members, n_steps, 0), dtype=np.float32))
        cell_lat = (np.concatenate(cell_lat_parts) if cell_lat_parts else np.empty(0)).astype(np.float64)
        cell_lon = (np.concatenate(cell_lon_parts) if cell_lon_parts else np.empty(0)).astype(np.float64)
        n_cells = sparse_data.shape[2]

        logger.info(f"  Max discharge: {running_max:.0f} m3/s")
        logger.info(f"  Sparse filter (RP{FILTER_RP}yr): kept {n_cells:,} of {n_cells_total:,} cells "
                    f"({100 * n_cells / n_cells_total:.2f}%)")

        cell_uparea_km2 = None
        if uparea_path is not None and n_cells > 0:
            try:
                cell_uparea_km2 = _load_uparea_values(cell_lat, cell_lon, uparea_path)
                below_500 = int(np.nansum(cell_uparea_km2 < 500.0))
                logger.info(f"  uparea tagged: {below_500:,} of {n_cells:,} cells below 500km^2 "
                            f"(JRC's own flood-extent-map catchment cutoff, tagged only")
            except Exception as e:
                logger.warning(f"  uparea tagging failed, continuing without it: {e}")
                cell_uparea_km2 = None

        zip_path.parent.mkdir(parents=True, exist_ok=True)
        store = None
        try:
            store = zarr.storage.ZipStore(str(zip_path), mode="w")
            root = zarr.open_group(store=store, mode="w")
            chunk_cells = min(n_cells, 4096) if n_cells > 0 else 1
            z = root.create_array(
                "data",
                shape=sparse_data.shape,
                chunks=(1, 1, chunk_cells),
                dtype="float32",
                compressors=BloscCodec(cname="zstd", clevel=3, shuffle=BloscShuffle.bitshuffle),
            )
            z[:] = sparse_data
            root.create_array("cell_lat", shape=cell_lat.shape, dtype="float64")[:] = cell_lat
            root.create_array("cell_lon", shape=cell_lon.shape, dtype="float64")[:] = cell_lon
            if cell_uparea_km2 is not None:
                root.create_array("cell_uparea_km2", shape=cell_uparea_km2.shape, dtype="float64")[:] = cell_uparea_km2

            member_numbers = pf_numbers + [51]
            root.attrs.update({
                "param": "dis24",
                "forecast_date": date_str,
                "leadtime_hours": [int(h) for h in LEADTIME_HOURS],
                "lat_min": float(lats.min()), "lat_max": float(lats.max()),
                "lon_min": float(lons.min()), "lon_max": float(lons.max()),
                "n_members": n_members,
                "member_numbers": member_numbers,
                "units": "m3 s-1",
                "n_cells_kept": int(n_cells),
                "n_cells_total": int(n_cells_total),
                "filter_threshold": f"RP{FILTER_RP}yr",
                "description": (
                    "GloFAS v5.0 operational ensemble river discharge (dis24, m3/s), "
                    "issued from the 00Z IFS ENS cycle, published once per calendar day. "
                    "Zarr index i -> ECMWF member member_numbers[i] (1-50=ENS pf, 51=control). "
                    "Matches TC_TRACKS.ENSEMBLE_MEMBER and wind/met pipeline member numbering. "
                    f"Steps: {LEADTIME_HOURS} hours (daily resolution). "
                    f"Clip: {LAT_MIN}S-{LAT_MAX}N. Values are NOT accumulated (unlike tp/ro), "
                    "each step is discharge in the preceding 24h, read directly, no differencing needed. "
                    "SPARSE FORMAT: 'data' is (member, step, n_cells), NOT a dense lat/lon grid, "
                    "only cells where >=1 member on >=1 day exceeded the RP2yr threshold are "
                    "included (see n_cells_kept/n_cells_total/filter_threshold attrs). Use "
                    "cell_lat/cell_lon (parallel arrays, same n_cells length) to locate each "
                    "stored cell, do not assume a rectangular lat/lon index. cell_uparea_km2 "
                    "(same length, if present) is GloFAS's own official upstream drainage area "
                    "per cell, a non-destructive tag not a filter, NaN where lookup failed."
                ),
            })
        except BaseException:
            if store is not None:
                store.close()
            zip_path.unlink(missing_ok=True)
            raise
        store.close()
    finally:
        if ens is not None:
            ens.close()
        if ctrl is not None:
            ctrl.close()

    size_mb = zip_path.stat().st_size / 1024 / 1024
    logger.info(f"  Written: {zip_path.name}  ({size_mb:.0f} MB)")
    return zip_path


# ---------------------------------------------------------------------------
# Snowflake stage upload (identical pattern to ecmwf_met_downloader.py)
# ---------------------------------------------------------------------------

def upload_to_snowflake_stage(zip_path: Path, stage_name: str, stage_path: str, conn) -> bool:
    """PUT a ZipStore file to a Snowflake internal stage."""
    stage_dir = '/'.join(stage_path.split('/')[:-1])
    put_sql = (
        f"PUT 'file://{zip_path.resolve().as_posix()}' "
        f"@{stage_name}/{stage_dir}/ "
        f"OVERWRITE=TRUE AUTO_COMPRESS=FALSE"
    )
    try:
        cursor = conn.cursor()
        try:
            cursor.execute(put_sql)
            result = cursor.fetchone()
        finally:
            cursor.close()
        status = result[6] if result else 'unknown'
        logger.info(f'  PUT {zip_path.name} -> @{stage_name}/{stage_path}  [{status}]')
        return status in ('UPLOADED', 'SKIPPED')
    except Exception as e:
        logger.error(f'  Stage upload failed: {e}')
        return False


def stage_file_exists(stage_name: str, stage_path: str, conn) -> bool:
    """Check whether a same-day file is already staged, to skip a redundant download
    entirely (across same-day re-runs that share one GloFAS file per day)."""
    try:
        cursor = conn.cursor()
        try:
            cursor.execute(f"LIST @{stage_name}/{stage_path}")
            return cursor.fetchone() is not None
        finally:
            cursor.close()
    except Exception as e:
        logger.warning(f"  Could not check stage for existing file: {e}")
        return False


def upload_to_blob(zip_path: Path, account_url: str, sas_token: str,
                    container: str, blob_path: str) -> bool:
    """Upload a ZipStore file to Azure Blob Storage. Same interface and blob_path
    shape as upload_to_snowflake_stage(); see ecmwf_met_downloader.py's own
    upload_to_blob() for the identical implementation and full docstring."""
    from azure.storage.blob import BlobServiceClient
    try:
        service_client = BlobServiceClient(account_url=account_url, credential=sas_token)
        blob_client = service_client.get_container_client(container).get_blob_client(blob_path)
        with open(zip_path, 'rb') as f:
            # max_concurrency enables the Azure SDK's chunked parallel upload
            # path; the default (1) uploads large files over a single
            # connection, which runs roughly 10-30x slower than Snowflake's own
            # multi-threaded stage PUT for files of this size (~200MB-1.2GB).
            blob_client.upload_blob(f, overwrite=True, max_concurrency=4)
        logger.info(f'  Uploaded {zip_path.name} -> blob:{container}/{blob_path}')
        return True
    except Exception as e:
        logger.error(f'  Blob upload failed: {e}')
        return False


def blob_file_exists(account_url: str, sas_token: str, container: str, blob_path: str) -> bool:
    """Blob equivalent of stage_file_exists(): same same-day dedup purpose."""
    from azure.storage.blob import BlobServiceClient
    try:
        service_client = BlobServiceClient(account_url=account_url, credential=sas_token)
        blob_client = service_client.get_container_client(container).get_blob_client(blob_path)
        return blob_client.exists()
    except Exception as e:
        logger.warning(f"  Could not check Blob for existing file: {e}")
        return False


def download_from_blob(account_url: str, sas_token: str, container: str,
                        blob_path: str, local_path: Path) -> bool:
    """Blob equivalent of the Snowflake-stage GET used by _try_stage_get():
    downloads one blob to a local path. Returns False (not raises) on any
    failure (missing blob, no permissions, network issue), so callers can
    fall through to a direct-from-source download tier, same contract as
    _try_stage_get()."""
    from azure.storage.blob import BlobServiceClient
    try:
        service_client = BlobServiceClient(account_url=account_url, credential=sas_token)
        blob_client = service_client.get_container_client(container).get_blob_client(blob_path)
        local_path.parent.mkdir(parents=True, exist_ok=True)
        # Download first, write to a temp file, then rename: a missing blob or a
        # failed download must never leave an empty or partial file at local_path
        data = blob_client.download_blob().readall()
        tmp_path = local_path.with_name(local_path.name + '.part')
        with open(tmp_path, 'wb') as f:
            f.write(data)
        tmp_path.replace(local_path)
        return True
    except Exception as e:
        logger.info(f"  Blob GET for {blob_path} failed or file not present: {e}")
        return False


# ---------------------------------------------------------------------------
# Main entry point
# ---------------------------------------------------------------------------

def download_glofas_forecast(
        date: Union[str, datetime],
        output_dir: str = DEFAULT_GLOFAS_DIR,
        snowflake_conn=None,
        snowflake_stage_name: Optional[str] = None,
        upload_to_stage: bool = True,
        data_pipeline_db: str = 'SNOWFLAKE',
        blob_account_url: Optional[str] = None,
        blob_sas_token: Optional[str] = None,
        blob_container: Optional[str] = None,
        cleanup_raw: bool = True,
        verbose: bool = True,
        threshold_source: str = "snowflake",
        threshold_local_dir: Union[str, Path] = f"{DEFAULT_GLOFAS_DIR}/{THRESHOLD_LOCAL_SUBDIR}",
        pre_submitted: Optional[Dict] = None,
) -> Dict:
    """
    Download GloFAS discharge forecast for one date, build Zarr ZipStore, store result.

    Args:
        date:                 Forecast date as 'YYYY-MM-DD' or datetime (the TC pipeline's
                               run date; GloFAS's cache key is date-only regardless of run_time)
        output_dir:           Working directory for raw NetCDF + ZipStore files
        snowflake_conn:       Active Snowflake connection (required if upload_to_stage=True,
                               or if threshold_source='snowflake')
        snowflake_stage_name: Stage name without @ (e.g. 'AOTS_ANALYSIS')
        upload_to_stage:      If True, upload ZipStore to the destination named by
                               data_pipeline_db; if False, keep local
        data_pipeline_db:     'SNOWFLAKE' (PUT to Snowflake stage) or 'BLOB' (upload to Azure
                               Blob Storage): which remote destination upload_to_stage=True
                               actually uploads to
        blob_account_url:     Azure Storage account URL (required if data_pipeline_db=='BLOB')
        blob_sas_token:       Container-scoped SAS token (required if data_pipeline_db=='BLOB')
        blob_container:       Blob container name (required if data_pipeline_db=='BLOB')
        cleanup_raw:          Delete raw NetCDF files after Zarr is built
        verbose:              Log progress
        threshold_source:     'snowflake' (default), 'local', or 'blob': where to read the
                               cached RP2 threshold file from for sparse cell filtering (see
                               setup_glofas_thresholds.py; GLOFAS_THRESHOLD_SOURCE env var)
        threshold_local_dir:  Local dir containing rl_2.0.nc, used when threshold_source='local'
        pre_submitted:        Optional {'actual_date', 'requests'} from an earlier
                               submit_glofas_requests() call (GLOFAS_MODE=submit, see
                               glofas_pipeline_core.py). When given, skips a fresh
                               download_with_fallback() submission and instead calls
                               resume_glofas_download() to wait-then-download the
                               already-submitted requests, the cost-saving submit/
                               process split. When None (default), behaves exactly as
                               before: submits fresh and blocks through the full wait.

    Returns dict: success, zip_path, stage_path, forecast_date (date actually used,
                  may lag the requested date; see module docstring), param.
    """
    forecast_date = datetime.strptime(date, '%Y-%m-%d') if isinstance(date, str) else date
    date_str = forecast_date.strftime("%Y%m%d")

    output_path = Path(output_dir)
    raw_dir = output_path / 'raw_tmp'
    output_path.mkdir(parents=True, exist_ok=True)
    raw_dir.mkdir(exist_ok=True)

    if verbose:
        logger.info('=' * 70)
        logger.info(f'GloFAS v5.0, riverine discharge  {forecast_date.strftime("%Y-%m-%d")}')
        logger.info(f'  Steps: {len(LEADTIME_HOURS)} (24-168h daily)  |  Members: 51 (50 pf + 1 control)')
        logger.info(f'  Spatial: {LAT_MIN} deg - {LAT_MAX} deg  |  Cadence: once/calendar day')
        logger.info('=' * 70)

    # SAME-DAY dedup only (lag=0): catches same-day re-runs (the 19:00 retry, manual
    # dispatches), per stage_file_exists()'s own docstring. It does not loop over
    # MAX_PUBLICATION_LAG_DAYS: a lag>0 match would only prove YESTERDAY's file
    # exists, which says nothing about whether today's CDS request has been made. The actual multi-day publication-lag fallback is
    # already implemented correctly, further down, in download_with_fallback()
    # (and in resume_glofas_download() for the pre_submitted path), both of
    # which genuinely attempt today first and only fall back to an earlier day
    # once that real attempt comes back empty. This early check exists purely to
    # skip a redundant call when today's own work is already done; it must never
    # substitute for that real fallback logic.
    candidate = forecast_date
    candidate_str = date_str
    candidate_path = output_path / candidate_str / f'river_{candidate_str}.zarr.zip'
    remote_ready = upload_to_stage and (
        (data_pipeline_db == 'BLOB' and blob_account_url and blob_sas_token and blob_container)
        or (data_pipeline_db != 'BLOB' and snowflake_conn and snowflake_stage_name)
    )

    def _remote_exists(path: str) -> bool:
        if data_pipeline_db == 'BLOB':
            return blob_file_exists(blob_account_url, blob_sas_token, blob_container, path)
        return stage_file_exists(snowflake_stage_name, path, snowflake_conn)

    def _remote_upload(local_path: Path, path: str) -> bool:
        if data_pipeline_db == 'BLOB':
            return upload_to_blob(local_path, blob_account_url, blob_sas_token, blob_container, path)
        return upload_to_snowflake_stage(local_path, snowflake_stage_name, path, snowflake_conn)

    def _remote_download(path: str, local_path: Path) -> bool:
        """Materializes an already-staged remote Zarr to `local_path`. Needed so a
        day-level cache hit still leaves run_glofas_extent_pipeline() a real local
        zip_path to open (see the `if remote_ready:` branch below's own comment)."""
        if data_pipeline_db == 'BLOB':
            return download_from_blob(blob_account_url, blob_sas_token, blob_container, path, local_path)
        try:
            local_path.parent.mkdir(parents=True, exist_ok=True)
            cur = snowflake_conn.cursor()
            try:
                cur.execute(f"GET @{snowflake_stage_name}/{path} file://{local_path.parent}")
            finally:
                cur.close()
            return local_path.exists()
        except Exception as e:
            logger.info(f"  Stage GET for {path} failed: {e}")
            return False

    if candidate_path.exists():
        if remote_ready:
            candidate_stage_path = f'glofas/{candidate_str}/river_{candidate_str}.zarr.zip'
            if not _remote_exists(candidate_stage_path):
                ok = _remote_upload(candidate_path, candidate_stage_path)
                if not ok:
                    return {'success': False, 'zip_path': candidate_path, 'stage_path': None,
                             'forecast_date': candidate, 'param': 'dis24', 'cached': False}
            logger.info(f'  {candidate_stage_path}, day-level cache hit (local file, confirmed on the remote store)')
            return {'success': True, 'zip_path': candidate_path, 'stage_path': candidate_stage_path,
                     'forecast_date': candidate, 'param': 'dis24', 'cached': True}

        logger.info(f'  {candidate_path.name} already exists locally, skipping (day-level cache hit)')
        return {'success': True, 'zip_path': candidate_path, 'stage_path': None,
                 'forecast_date': candidate, 'param': 'dis24', 'cached': True}

    if remote_ready:
        candidate_stage_path = f'glofas/{date_str}/river_{date_str}.zarr.zip'
        if _remote_exists(candidate_stage_path):
            # Materialize a local copy even on a cache hit: extent masking
            # (run_glofas_extent_pipeline) needs a real local zip_path to open, so runs
            # that find the raw discharge already staged (e.g. a manual re-dispatch, or
            # a retry after an extent step failed downstream of a successful discharge
            # upload) still get extent masking.
            local_download_path = output_path / date_str / f'river_{date_str}.zarr.zip'
            if _remote_download(candidate_stage_path, local_download_path):
                logger.info(f'  {candidate_stage_path} already staged, downloaded locally for extent masking (day-level cache hit)')
                return {'success': True, 'zip_path': local_download_path, 'stage_path': candidate_stage_path,
                         'forecast_date': forecast_date, 'param': 'dis24', 'cached': True}
            logger.warning(f'  {candidate_stage_path} already staged, but could not download it locally; '
                            f'extent masking will be skipped this run')
            return {'success': True, 'zip_path': None, 'stage_path': candidate_stage_path,
                     'forecast_date': forecast_date, 'param': 'dis24', 'cached': True}

    # Step 1: Download. Two paths:
    #  - pre_submitted given (GLOFAS_MODE=process, resuming an earlier submit step):
    #    wait-then-download the already-submitted requests, date fallback already
    #    resolved at submit time.
    #  - pre_submitted=None (default, and GLOFAS_MODE=submit's own fallback when it
    #    finds nothing to resume from): submit-and-block-through-
    #    the-full-wait behavior.
    if pre_submitted is not None:
        actual_date = pre_submitted['actual_date']
        try:
            paths = resume_glofas_download(pre_submitted['requests'], actual_date, raw_dir)
        except RuntimeError as e:
            # resume_glofas_download()'s own config-format guard (e.g. a legacy
            # 'UID:APIKEY'-format CDSAPI_KEY) raises rather than returning None, so
            # this is surfaced loudly and distinctly here instead of being silently
            # retried as an ordinary transient resume failure below.
            logger.error(f"  Resuming pre-submitted CDS requests for "
                         f"{actual_date.strftime('%Y-%m-%d')} hit a configuration problem, not a "
                         f"transient failure: {e}. Falling back to a fresh submit-and-block "
                         f"for this run, but the underlying CDSAPI_KEY format issue should be "
                         f"fixed so future GLOFAS_MODE=submit/process runs work as intended")
            paths = None
        if paths is None:
            # Resuming failed (e.g. a transient network blip reattaching, or the
            # request expired/errored during the submit->process gap), fall back
            # to a fresh submit-and-block.
            logger.warning(f"  Resuming pre-submitted CDS requests for "
                            f"{actual_date.strftime('%Y-%m-%d')} failed, falling back to a "
                            f"fresh submit-and-block")
            result = download_with_fallback(forecast_date, raw_dir)
            if result is None:
                return {'success': False, 'zip_path': None, 'stage_path': None,
                         'forecast_date': forecast_date, 'param': 'dis24', 'cached': False}
        else:
            result = {'paths': paths, 'actual_date': actual_date}
    else:
        result = download_with_fallback(forecast_date, raw_dir)
        if result is None:
            return {'success': False, 'zip_path': None, 'stage_path': None,
                     'forecast_date': forecast_date, 'param': 'dis24', 'cached': False}
    actual_date = result['actual_date']

    # Step 1.5: Locate the cached RP2 threshold file (required for sparse filtering)
    try:
        threshold_path = _fetch_threshold_file(
            threshold_source, threshold_local_dir,
            snowflake_conn=snowflake_conn, snowflake_stage_name=snowflake_stage_name,
            cache_dir=output_path / THRESHOLD_LOCAL_SUBDIR,
            blob_account_url=blob_account_url, blob_sas_token=blob_sas_token, blob_container=blob_container,
        )
    except Exception as e:
        logger.error(f'  Could not load RP2 threshold file: {e}')
        return {'success': False, 'zip_path': None, 'stage_path': None,
                 'forecast_date': forecast_date, 'param': 'dis24', 'cached': False}

    # Step 1.6: Locate the cached uparea file (best-effort, a tag, not required
    # for the sparse filter itself, so a failure here logs and continues rather
    # than failing the whole run the way a missing RP2 threshold does).
    uparea_path = None
    try:
        uparea_path = _fetch_uparea_file(
            threshold_source, threshold_local_dir,
            snowflake_conn=snowflake_conn, snowflake_stage_name=snowflake_stage_name,
            cache_dir=output_path / THRESHOLD_LOCAL_SUBDIR,
            blob_account_url=blob_account_url, blob_sas_token=blob_sas_token, blob_container=blob_container,
        )
    except Exception as e:
        logger.warning(f'  Could not load uparea file, continuing without cell_uparea_km2 tagging: {e}')

    # Step 2: Build Zarr ZipStore
    try:
        zip_path = build_zarr_zipstore(result['paths'], actual_date, output_path, threshold_path,
                                        uparea_path=uparea_path)
    except Exception as e:
        logger.error(f'  Zarr build failed: {e}')
        return {'success': False, 'zip_path': None, 'stage_path': None,
                 'forecast_date': forecast_date, 'param': 'dis24', 'cached': False}

    # Step 3: Upload to the configured remote destination (or keep local)
    stage_path = None
    if upload_to_stage:
        if not remote_ready:
            missing = ('blob_account_url/blob_sas_token/blob_container' if data_pipeline_db == 'BLOB'
                       else 'snowflake_conn/snowflake_stage_name')
            logger.error(f'  {missing} required for upload (data_pipeline_db={data_pipeline_db})')
            return {'success': False, 'zip_path': zip_path, 'stage_path': None,
                     'forecast_date': forecast_date, 'param': 'dis24', 'cached': False}

        actual_date_str = actual_date.strftime("%Y%m%d")
        stage_path = f'glofas/{actual_date_str}/{zip_path.name}'
        ok = _remote_upload(zip_path, stage_path)
        if not ok:
            return {'success': False, 'zip_path': zip_path, 'stage_path': None,
                     'forecast_date': forecast_date, 'param': 'dis24', 'cached': False}

    # Step 4: Clean up raw NetCDF files
    if cleanup_raw:
        for f in raw_dir.glob('*.nc'):
            f.unlink(missing_ok=True)
        if verbose:
            logger.info(f'  Cleaned up raw NetCDF files from {raw_dir}')

    if verbose:
        if stage_path and data_pipeline_db == 'BLOB':
            destination = f'blob:{blob_container}/{stage_path}'
        elif stage_path:
            destination = f'@{snowflake_stage_name}/{stage_path}'
        else:
            destination = str(zip_path)
        logger.info(f'  Done, {destination}')

    return {
        'success': True,
        'zip_path': zip_path,
        'stage_path': stage_path,
        'forecast_date': actual_date,
        'param': 'dis24',
        'cached': False,
    }
