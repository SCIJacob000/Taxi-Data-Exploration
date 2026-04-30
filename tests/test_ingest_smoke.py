"""
Smoke tests for `scripts/ingest.py` — no network, tiny synthetic data.

Why smoke (not full ETL integration)?
    Real ingest downloads multi-GB Parquet; CI and local dev need fast feedback that
    rename maps, cleaning gates, and SQLite I/O still line up after refactors.

Run from project root:  python -m pytest tests/ -q
"""

from __future__ import annotations

import sqlite3
import sys
from pathlib import Path

import pandas as pd
import pytest

# Import ingest as a top-level module (scripts/ is not a package)
_PROJECT = Path(__file__).resolve().parents[1]
_scripts = str(_PROJECT / "scripts")
if _scripts not in sys.path:
    sys.path.insert(0, _scripts)

import ingest  # noqa: E402


@pytest.fixture
def tiny_zones_csv(tmp_path: Path) -> Path:
    # Minimal TLC-shaped CSV on disk (same column *names* ingest expects, case-insensitive).
    p = tmp_path / "taxi_zone_lookup.csv"
    p.write_text(
        "LocationID,Borough,Zone,service_zone\n"
        "1,EWR,Newark Airport,EWR\n"
        "2,Manhattan,Times Sq, Yellow\n",
        encoding="utf-8",
    )
    return p


def _minimal_raw_trips_row(**overrides) -> dict:
    """
    One Parquet-style row: TLC column names before PARQUET_TO_DB_RENAMES.
    All numeric/datetime values satisfy clean_trips so a single row survives all gates
    unless overrides inject a bad value.
    """
    base = {
        "VendorID": 1,
        "tpep_pickup_datetime": pd.Timestamp("2024-01-10 12:00:00"),
        "tpep_dropoff_datetime": pd.Timestamp("2024-01-10 12:20:00"),
        "passenger_count": 2.0,
        "trip_distance": 3.5,
        "RatecodeID": 1.0,
        "store_and_fwd_flag": "N",
        "PULocationID": 2.0,
        "DOLocationID": 1.0,
        "payment_type": 1.0,
        "fare_amount": 12.5,
        "extra": 0.5,
        "mta_tax": 0.5,
        "tip_amount": 2.0,
        "tolls_amount": 0.0,
        "improvement_surcharge": 0.3,
        "total_amount": 16.0,
        "congestion_surcharge": 0.0,
        "airport_fee": 0.0,
    }
    base.update(overrides)
    return base


def test_load_taxi_zones_csv_parses_and_normalizes(tiny_zones_csv: Path) -> None:
    """
    BEGIN
      READ tiny zones CSV  →  call load_taxi_zones_csv
      ASSERT columns normalized (snake_case ids) and row count matches file
    END

    Why: JOINs in SQL use location_id; if column detection drifts, ingest fails late.
    """
    z = ingest.load_taxi_zones_csv(tiny_zones_csv)
    assert len(z) == 2
    assert set(z.columns) >= {"location_id", "borough", "zone", "service_zone"}
    assert z["location_id"].tolist() == [1, 2]


def test_subset_and_rename_minimal() -> None:
    """
    BEGIN
      BUILD 1-row DataFrame with TLC (Parquet) names
      MAP Parquet → DB column names  →  subset_and_rename_trips
      ASSERT required renames present (e.g. pu_location_id)
    END

    Why: Parquet schema varies by month; this step must stay stable for clean_trips.
    """
    raw = pd.DataFrame([_minimal_raw_trips_row()])
    out = ingest.subset_and_rename_trips(raw)
    assert "tpep_pickup_datetime" in out.columns
    assert "pu_location_id" in out.columns
    assert len(out) == 1


def test_clean_trips_drops_time_order_violation() -> None:
    """
    BEGIN
      ROW_A := valid trip
      ROW_B := dropoff timestamp BEFORE pickup  (impossible)
      clean_trips(ROW_A, ROW_B)
      ASSERT only ROW_A remains; report.after_time_order == 1
    END

    Why: Catches accidental edits that disable the “dropoff > pickup” gate
         (Silent bad data is worse than a hard test failure here.)
    """
    raw = pd.DataFrame(
        [
            _minimal_raw_trips_row(),  # valid
            _minimal_raw_trips_row(
                tpep_pickup_datetime=pd.Timestamp("2024-01-10 15:00:00"),
                tpep_dropoff_datetime=pd.Timestamp("2024-01-10 14:00:00"),  # before pickup
            ),
        ]
    )
    trips = ingest.subset_and_rename_trips(raw)
    rep = ingest.CleaningReport()
    clean = ingest.clean_trips(trips, rep)
    assert rep.initial_rows == 2
    assert rep.after_time_order == 1
    assert len(clean) == 1


def test_write_sqlite_roundtrip(tmp_path: Path, tiny_zones_csv: Path) -> None:
    """
    BEGIN
      zones := load_taxi_zones_csv(fixture)
      trips := subset → clean (1 valid row)
      write_sqlite(zones, trips, temp_db)
      OPEN sqlite temp_db
      ASSERT taxi_zones and trips exist, counts and key columns as expected
    END

    Why: End-to-end I/O: indexes, dtypes-to-SQL, and table names are easy to break
         when changing write_sqlite or column lists.
    """
    raw = pd.DataFrame([_minimal_raw_trips_row()])
    trips = ingest.subset_and_rename_trips(raw)
    rep = ingest.CleaningReport()
    clean = ingest.clean_trips(trips, rep)
    zones = ingest.load_taxi_zones_csv(tiny_zones_csv)
    db = tmp_path / "smoke.db"
    ingest.write_sqlite(zones, clean, db)

    with sqlite3.connect(db) as conn:
        n_z = conn.execute("SELECT COUNT(*) FROM taxi_zones").fetchone()[0]
        n_t = conn.execute("SELECT COUNT(*) FROM trips").fetchone()[0]
        cols = [r[1] for r in conn.execute("PRAGMA table_info(trips)").fetchall()]

    assert n_z == 2
    assert n_t == 1
    assert "pu_location_id" in cols
    assert "fare_amount" in cols
