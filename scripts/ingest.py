#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
This script is the **ETL spine** of the NYC Yellow Taxi project:

  [Download] → [Load with Pandas] → [Clean / validate] → [Load into SQLite]

Design goals
------------
1. **Reproducibility:** Anyone with Python 3.11+ can rebuild the same local DB.
2. **Transparency:** Print how many rows were removed at each cleaning step so
   exclusions are explicit and auditable.
3. **Stable schema:** The notebook and `sql/*.sql` files expect consistent
   tables (`taxi_zones`, `trips`) and column names.

Pseudocode of the full pipeline
-------------------------------
    BEGIN
      PARSE CLI ARGS (year-month, paths, skip-download flag)

      IF NOT skip_download:
          DOWNLOAD yellow_tripdata_YYYY-MM.parquet  → data/raw/
          DOWNLOAD taxi_zone_lookup.csv            → data/raw/

      LOAD taxi_zone_lookup.csv → DataFrame `zones`
          NORMALIZE column names to snake_case
          WRITE TABLE `taxi_zones` (primary key = location_id)

      LOAD parquet → DataFrame `trips_raw`
          SELECT / RENAME columns we care about (ignore extras safely)

      CLEAN `trips_raw` → `trips_clean`
          STEP A: Parse datetimes; compute trip duration.
          STEP B: Drop impossible time order (dropoff before pickup).
          STEP C: Drop non-positive distance / fare / total (bad meter rows).
          STEP D: Drop out-of-range outliers (distance, duration, total cap).
          STEP E: Drop passenger_count outside 1–6.
          STEP F: Coerce numerics; drop rows with negative tip_amount or tolls_amount
                  (see docstring under clean_trips for rationale).

      WRITE TABLE `trips` (replace: full rebuild each run)

      PRINT summary: row counts, pct retained, DB path
    END

Section headers below group related code (URLs, thresholds, cleaning, SQLite I/O).
"""

from __future__ import annotations

import argparse
import json
import sqlite3
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pandas as pd
import requests

# URLs and HTTP behavior
# NYC TLC publishes Parquet under CloudFront. The public pattern:
#   https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_YYYY-MM.parquet
#
# Some networks / bots get HTTP 403; set a browser-like User-Agent and
# support loading from disk via --parquet / --zones-csv when needed.

TLC_TRIPDATA_BASE = "https://d37ci6vzurychx.cloudfront.net/trip-data"
TLC_ZONE_LOOKUP_URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"

# Conservative request headers — helps with CDNs that filter generic clients.
DEFAULT_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (compatible; NYC-Taxi-EDA/1.0; +https://www.nyc.gov/site/tlc/)"
    )
}

# Default month: **January 2024** — recent, well-documented Yellow schema.
DEFAULT_YEAR_MONTH = "2024-01"


# These cutoffs remove implausible meter readings and extreme outliers.
# Adjust if a given month needs different bounds (e.g. stricter distance cap).
MAX_TRIP_DISTANCE_MILES = 100.0
MAX_TRIP_DURATION_HOURS = 24.0

# TLC materials sometimes cite very high but finite caps for obvious error spikes.
# We use 5000 USD as a generous “telemetry ceiling” for a single trip; adjust if
# your month includes validated outliers you want to study.
MAX_TOTAL_AMOUNT_USD = 5000.0


@dataclass
class CleaningReport:
#Lightweight audit trail printed at the end.
    initial_rows: int = 0
    after_datetime_parse: int = 0
    after_time_order: int = 0
    after_distance_fare_positivity: int = 0
    after_outlier_caps: int = 0
    after_passenger_rules: int = 0
    after_numeric_sanity: int = 0
    notes: dict[str, Any] = field(default_factory=dict)

    def pct_retained(self) -> float:
        if self.initial_rows == 0:
            return 0.0
        return 100.0 * self.after_numeric_sanity / self.initial_rows


# Filesystem helpers

def project_root() -> Path:
    """
    Resolve `nyc-taxi-eda/` as the parent of `scripts/`.

    So you can run:
        python scripts/ingest.py
    from the project root and still find `data/raw` predictably.
    """
    return Path(__file__).resolve().parent.parent


def ensure_dir(path: Path) -> None:
    path.mkdir(parents=True, exist_ok=True)



# Download layer


def download_file(url: str, dest: Path, *, timeout_s: int = 120) -> None:
    # Stream download to `dest` (memory-safe for large Parquet).
    # Raises: requests.HTTPError on non-200 responses (caller may catch and suggest --parquet).
    ensure_dir(dest.parent)
    with requests.get(url, headers=DEFAULT_HEADERS, stream=True, timeout=timeout_s) as resp:
        resp.raise_for_status()
        with dest.open("wb") as fh:
            for chunk in resp.iter_content(chunk_size=1024 * 1024):
                if chunk:
                    fh.write(chunk)


def yellow_parquet_url(year_month: str) -> str:
    # Build canonical TLC URL for Yellow Taxi Parquet for YYYY-MM.
    return f"{TLC_TRIPDATA_BASE}/yellow_tripdata_{year_month}.parquet"


# Schema mapping (Parquet / TLC → SQLite column names)
# We normalize to **snake_case** so SQL in the notebook reads cleanly:
# Rename map **after** reading whatever the file actually contains.

PARQUET_TO_DB_RENAMES: dict[str, str] = {
    "VendorID": "vendor_id",
    "tpep_pickup_datetime": "tpep_pickup_datetime",
    "tpep_dropoff_datetime": "tpep_dropoff_datetime",
    "passenger_count": "passenger_count",
    "trip_distance": "trip_distance",
    "RatecodeID": "ratecode_id",
    "store_and_fwd_flag": "store_and_fwd_flag",
    "PULocationID": "pu_location_id",
    "DOLocationID": "do_location_id",
    "payment_type": "payment_type",
    "fare_amount": "fare_amount",
    "extra": "extra",
    "mta_tax": "mta_tax",
    "tip_amount": "tip_amount",
    "tolls_amount": "tolls_amount",
    "improvement_surcharge": "improvement_surcharge",
    "total_amount": "total_amount",
    "congestion_surcharge": "congestion_surcharge",
    "Airport_fee": "airport_fee",
    "airport_fee": "airport_fee",
    "cbd_congestion_fee": "cbd_congestion_fee",
}

# Order we *prefer* for the `trips` table.
TRIPS_COLUMN_ORDER: list[str] = [
    "vendor_id",
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "trip_duration_seconds",
    "ratecode_id",
    "store_and_fwd_flag",
    "pu_location_id",
    "do_location_id",
    "payment_type",
    "fare_amount",
    "extra",
    "mta_tax",
    "tip_amount",
    "tolls_amount",
    "improvement_surcharge",
    "total_amount",
    "congestion_surcharge",
    "airport_fee",
    "cbd_congestion_fee",
]


def load_taxi_zones_csv(path: Path) -> pd.DataFrame:
    # Load TLC `taxi_zone_lookup.csv` into a tidy zones table.
    
    zones = pd.read_csv(path)

    # Case-insensitive column match for minor TLC formatting drift.

    colmap = {c.lower(): c for c in zones.columns}
    required = ["locationid", "borough", "zone", "service_zone"]
    for r in required:
        if r not in colmap:
            raise ValueError(f"Zones CSV missing expected column (case-insensitive): {r}")

    zones = zones.rename(
        columns={
            colmap["locationid"]: "location_id",
            colmap["borough"]: "borough",
            colmap["zone"]: "zone",
            colmap["service_zone"]: "service_zone",
        }
    )
    zones["location_id"] = pd.to_numeric(zones["location_id"], errors="coerce").astype("Int64")
    zones = zones.dropna(subset=["location_id"])
    zones["location_id"] = zones["location_id"].astype(int)
    zones["borough"] = zones["borough"].astype(str)
    zones["zone"] = zones["zone"].astype(str)
    zones["service_zone"] = zones["service_zone"].astype(str)
    return zones


def read_yellow_parquet(path: Path) -> pd.DataFrame:
    # Read Parquet with PyArrow backend (installed via `pyarrow`).
    return pd.read_parquet(path, engine="pyarrow")


def subset_and_rename_trips(raw: pd.DataFrame) -> pd.DataFrame:
    """
    Pseudocode:
        FOR each (old_name, new_name) in PARQUET_TO_DB_RENAMES:
            IF old_name IN raw.columns:
                COPY column to output as new_name
        ADD trip_duration_seconds LATER in cleaning (needs parsed datetimes)

    We only pull columns that exist so the pipeline survives schema drift.
    """
    pieces: dict[str, pd.Series] = {}
    for old, new in PARQUET_TO_DB_RENAMES.items():
        if old in raw.columns:
            pieces[new] = raw[old]

    if "tpep_pickup_datetime" not in pieces or "tpep_dropoff_datetime" not in pieces:
        raise ValueError("Parquet missing required datetime columns.")

    trips = pd.DataFrame(pieces)
    return trips

# Cleaning logic “data quality contract”

def clean_trips(trips: pd.DataFrame, report: CleaningReport) -> pd.DataFrame:
    """
    Apply sequential filters; update `report` after each major gate.

    DATA NOTE :
    TLC documents that **credit-card tips** populate `tip_amount`; **cash tips
    are often not recorded** in this field. Comparisons of tips by
    `payment_type` can be misleading unless that limitation is stated with the
    results.

    DESIGN CHOICE: 
    Negative `tip_amount` or `tolls_amount` is almost surely bad data.
    We **drop** rows with negative tip/toll rather than silently clipping,
    to avoid inventing “half-real” trips. 
    """
    df = trips.copy()
    report.initial_rows = len(df)

    # --- STEP A: datetimes + duration ---
    # coerce errors → NaT so we can drop bad timestamps explicitly
    df["tpep_pickup_datetime"] = pd.to_datetime(df["tpep_pickup_datetime"], errors="coerce")
    df["tpep_dropoff_datetime"] = pd.to_datetime(df["tpep_dropoff_datetime"], errors="coerce")
    df = df.dropna(subset=["tpep_pickup_datetime", "tpep_dropoff_datetime"])
    report.after_datetime_parse = len(df)

    df["trip_duration_seconds"] = (
        df["tpep_dropoff_datetime"] - df["tpep_pickup_datetime"]
    ).dt.total_seconds()

    # --- STEP B: temporal impossibilities ---
    # dropoff strictly after pickup (zero-second trips are very rare, meter on/off same second)
    df = df[df["trip_duration_seconds"] > 0]
    report.after_time_order = len(df)

    # --- STEP C: core positivity constraints (meter semantics) ---
    df["trip_distance"] = pd.to_numeric(df["trip_distance"], errors="coerce")
    df["fare_amount"] = pd.to_numeric(df["fare_amount"], errors="coerce")
    df["total_amount"] = pd.to_numeric(df["total_amount"], errors="coerce")

    df = df.dropna(subset=["trip_distance", "fare_amount", "total_amount"])
    df = df[(df["trip_distance"] > 0) & (df["fare_amount"] > 0) & (df["total_amount"] > 0)]
    report.after_distance_fare_positivity = len(df)

    # --- STEP D: outlier caps (extreme errors / fraud-like spikes) ---
    max_seconds = MAX_TRIP_DURATION_HOURS * 3600.0
    df = df[
        (df["trip_distance"] <= MAX_TRIP_DISTANCE_MILES)
        & (df["trip_duration_seconds"] <= max_seconds)
        & (df["total_amount"] <= MAX_TOTAL_AMOUNT_USD)
    ]
    report.after_outlier_caps = len(df)

    # --- STEP E: passenger_count rules ---
    if "passenger_count" in df.columns:
        df["passenger_count"] = pd.to_numeric(df["passenger_count"], errors="coerce")
        # Valid NYC yellow occupancy for analysis: 1–6. 0 is usually “unknown”.
        df = df[df["passenger_count"].between(1, 6)]
    report.after_passenger_rules = len(df)

    # --- STEP F: numeric coercion for money + ids; drop negative tips/tolls ---
    money_cols = ["tip_amount", "tolls_amount", "extra", "mta_tax", "improvement_surcharge", "congestion_surcharge"]
    for c in money_cols:
        if c in df.columns:
            df[c] = pd.to_numeric(df[c], errors="coerce").fillna(0.0)

    optional_fee_cols = ["airport_fee", "cbd_congestion_fee"]
    for c in optional_fee_cols:
        if c in df.columns:
            df[c] = pd.to_numeric(df[c], errors="coerce").fillna(0.0)

    for c in ("tip_amount", "tolls_amount"):
        if c in df.columns:
            df = df[df[c] >= 0]

    id_cols = ["vendor_id", "ratecode_id", "payment_type", "pu_location_id", "do_location_id"]
    for c in id_cols:
        if c in df.columns:
            df[c] = pd.to_numeric(df[c], errors="coerce")

    # store_and_fwd_flag: keep as short text if present
    if "store_and_fwd_flag" in df.columns:
        df["store_and_fwd_flag"] = df["store_and_fwd_flag"].astype(str)

    report.after_numeric_sanity = len(df)

    # --- Final column ordering (stable schema for SQLite) ---
    ordered = [c for c in TRIPS_COLUMN_ORDER if c in df.columns]
    remainder = [c for c in df.columns if c not in ordered]
    df = df[ordered + remainder]

    return df.reset_index(drop=True)


def write_sqlite(zones: pd.DataFrame, trips: pd.DataFrame, db_path: Path) -> None:
    """
    Create / replace SQLite tables.

    Why `if_exists="replace"`?
    -------------------------
    Each ingest run rebuilds the database from the same raw month and rules so
    outputs stay deterministic. For incremental loading, switch to append plus
    a deduplication key instead.

    Datetimes
    ---------
    Pandas `to_sql` will write datetime columns; SQLite stores them in a type-
    affinity way. For maximum portability in raw SQL, we also convert to ISO
    strings explicitly below (easy to read in DB Browser for SQLite).
    """
    ensure_dir(db_path.parent)

    if db_path.exists():
        db_path.unlink()

    # Convert timestamps to ISO strings for stable SQLite TEXT comparisons / display.
    trips_out = trips.copy()
    for col in ("tpep_pickup_datetime", "tpep_dropoff_datetime"):
        if col in trips_out.columns:
            trips_out[col] = trips_out[col].dt.strftime("%Y-%m-%d %H:%M:%S")

    with sqlite3.connect(db_path) as conn:
        conn.execute("PRAGMA journal_mode = WAL;")
        zones.to_sql("taxi_zones", conn, if_exists="replace", index=False)
        trips_out.to_sql("trips", conn, if_exists="replace", index=False)

        # Speed up zone + time and dimension filters used in sql/analysis_queries.sql.
        conn.execute("CREATE INDEX IF NOT EXISTS idx_trips_pu_time ON trips (pu_location_id, tpep_pickup_datetime);")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_trips_payment ON trips (payment_type);")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_trips_rate ON trips (ratecode_id);")


# CLI

def parse_args(argv: list[str]) -> argparse.Namespace:
    root = project_root()
    default_raw = root / "data" / "raw"
    default_db = root / "data" / "nyc_yellow.db"

    parser = argparse.ArgumentParser(
        description="Download NYC Yellow Taxi Parquet + TLC zone lookup; clean; load SQLite.",
    )
    parser.add_argument(
        "--year-month",
        default=DEFAULT_YEAR_MONTH,
        help=f"YYYY-MM trip month to download (default: {DEFAULT_YEAR_MONTH}).",
    )
    parser.add_argument(
        "--raw-dir",
        type=Path,
        default=default_raw,
        help="Directory for downloaded raw files.",
    )
    parser.add_argument(
        "--db-path",
        type=Path,
        default=default_db,
        help="Output SQLite database path.",
    )
    parser.add_argument(
        "--parquet",
        type=Path,
        default=None,
        help="Optional local Parquet path (skips Yellow download if also passing --skip-download or if file exists).",
    )
    parser.add_argument(
        "--zones-csv",
        type=Path,
        default=None,
        help="Optional local taxi_zone_lookup.csv (skips zone download when combined with --skip-download).",
    )
    parser.add_argument(
        "--skip-download",
        action="store_true",
        help="Do not hit the network; expect files already present (or use --parquet / --zones-csv).",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """
    Orchestration entrypoint.

    Returns:
        0 on success, non-zero on failure (missing files, HTTP errors, etc.).
    """
    args = parse_args(sys.argv[1:] if argv is None else argv)
    root = project_root()

    raw_dir: Path = args.raw_dir
    ensure_dir(raw_dir)

    ym: str = args.year_month
    parquet_path: Path = args.parquet or (raw_dir / f"yellow_tripdata_{ym}.parquet")
    zones_path: Path = args.zones_csv or (raw_dir / "taxi_zone_lookup.csv")

    # --- Download phase (optional) ---
    if not args.skip_download:
        try:
            print(f"[ingest] Downloading zones: {TLC_ZONE_LOOKUP_URL}")
            download_file(TLC_ZONE_LOOKUP_URL, zones_path)

            trip_url = yellow_parquet_url(ym)
            print(f"[ingest] Downloading trips: {trip_url}")
            download_file(trip_url, parquet_path)
        except requests.HTTPError as exc:
            print(
                "[ingest] HTTP error while downloading TLC data.\n"
                "        This sometimes happens on restricted networks.\n"
                "        Fix: download the Parquet + CSV in a browser, place them in data/raw, then run:\n"
                f"        python scripts/ingest.py --skip-download --year-month {ym}\n"
                f"        Details: {exc}",
                file=sys.stderr,
            )
            return 1
    else:
        if not parquet_path.exists():
            print(f"[ingest] Missing parquet at {parquet_path}", file=sys.stderr)
            return 2
        if not zones_path.exists():
            print(f"[ingest] Missing zones CSV at {zones_path}", file=sys.stderr)
            return 2

    # --- Load + transform ---
    print(f"[ingest] Loading zones: {zones_path}")
    zones = load_taxi_zones_csv(zones_path)

    print(f"[ingest] Loading parquet: {parquet_path}")
    raw_trips = read_yellow_parquet(parquet_path)
    trips = subset_and_rename_trips(raw_trips)

    report = CleaningReport()
    trips_clean = clean_trips(trips, report)

    print(f"[ingest] Writing SQLite: {args.db_path}")
    write_sqlite(zones, trips_clean, args.db_path)

    # --- Human-readable audit trail ---
    summary = {
        "year_month": ym,
        "db_path": str(args.db_path.resolve()),
        "rows_initial": report.initial_rows,
        "rows_final": report.after_numeric_sanity,
        "pct_retained": round(report.pct_retained(), 2),
        "gates": {
            "after_datetime_parse": report.after_datetime_parse,
            "after_time_order": report.after_time_order,
            "after_distance_fare_positivity": report.after_distance_fare_positivity,
            "after_outlier_caps": report.after_outlier_caps,
            "after_passenger_rules": report.after_passenger_rules,
            "after_numeric_sanity": report.after_numeric_sanity,
        },
        "thresholds": {
            "max_trip_distance_miles": MAX_TRIP_DISTANCE_MILES,
            "max_trip_duration_hours": MAX_TRIP_DURATION_HOURS,
            "max_total_amount_usd": MAX_TOTAL_AMOUNT_USD,
        },
    }
    print("[ingest] Cleaning summary (JSON):\n" + json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
