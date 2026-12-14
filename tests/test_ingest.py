"""
Unit and integration tests for SkyPoints validation and ingestion (Milestone 2).
"""

from datetime import date, datetime
from pathlib import Path
import pytest

from src.db import get_connection, init_db
from src.ingest import (
    CSV_FORMATS,
    FLAT_FILE_FORMATS,
    load_to_raw_and_stage,
    parse_country_csv,
    parse_flat_file,
)
from src.validate import (
    compute_age,
    is_stale_member,
    normalize_country,
    parse_date_flexible,
    validate_and_transform_record,
)


@pytest.fixture
def db_conn():
    """Provide a fresh in-memory DuckDB instance initialized with the DDL."""
    conn = get_connection(":memory:")
    init_db(conn)
    yield conn
    conn.close()


# --- Unit Tests: Validation & Derived Columns ---

def test_country_normalization():
    assert normalize_country("AU") == "AUS"
    assert normalize_country("PHIL") == "PHL"
    assert normalize_country(" usa ") == "USA"
    assert normalize_country("UNKNOWN") is None


def test_parse_date_flexible_handles_unpadded_usa_dates():
    # 7-digit date '6152022' should pad to '06152022' -> 2022-06-15
    assert parse_date_flexible("6152022", ["%m%d%Y"]) == date(2022, 6, 15)
    assert parse_date_flexible("2021-13-13", ["%Y-%m-%d"]) is None
    assert parse_date_flexible("NULL", ["%Y-%m-%d"]) is None


def test_compute_age_and_stale_member():
    ref = date(2024, 1, 15)
    assert compute_age(date(1985, 5, 3), as_of=ref) == 38
    assert compute_age(None, as_of=ref) is None

    # 90 days exactly -> not stale; 91 days -> stale
    assert is_stale_member(date(2023, 10, 17), as_of=ref) is False
    assert is_stale_member(date(2023, 10, 16), as_of=ref) is True
    assert is_stale_member(None, as_of=ref) is True


def test_validate_quarantines_invalid_record():
    bad_record = {
        "member_id": "",
        "member_name": "Bad User",
        "enrollment_date": "2021-13-13",
        "last_flight_date": "2022-01-01",
        "tier_code": "INVALID",
        "country": "ZZ",
        "dob": "1990-01-01",
        "source_file": "test.csv",
        "load_timestamp": datetime.now(),
    }
    cleaned, error = validate_and_transform_record(bad_record, CSV_FORMATS["AUS"])
    assert cleaned is None
    assert "Missing mandatory field: member_id" in error
    assert "Invalid or missing country" in error
    assert "Invalid enrollment_date" in error
    assert "Invalid tier_code" in error


# --- Integration Tests: Raw -> Staging & Quarantine ---

def test_flat_file_ingestion_and_derived_columns(db_conn):
    records = parse_flat_file(Path("data/raw/members_sample.txt"))
    summary = load_to_raw_and_stage(
        db_conn, records, FLAT_FILE_FORMATS, as_of=date(2024, 1, 15)
    )

    assert summary == {"raw": 5, "staged": 5, "quarantined": 0}

    countries = {
        row[0]
        for row in db_conn.execute("SELECT country_code FROM staging.members_staged").fetchall()
    }
    assert countries == {"USA", "IND", "PHL", "CAN", "AUS"}

    # Verify Age & Stale_Member for Elena (DOB 03051985, Last Flight 2012-10-13)
    age, stale = db_conn.execute(
        "SELECT age, stale_member FROM staging.members_staged WHERE member_id = '223457'"
    ).fetchone()
    assert age == 38
    assert stale is True


def test_aus_csv_quarantines_invalid_date(db_conn):
    records = parse_country_csv(Path("data/raw/AUS(Sheet1).csv"), "AUS")
    summary = load_to_raw_and_stage(db_conn, records, CSV_FORMATS["AUS"])

    assert summary == {"raw": 3, "staged": 2, "quarantined": 1}

    q_id, q_reason = db_conn.execute(
        "SELECT member_id, rejection_reason FROM staging.members_quarantine"
    ).fetchone()
    assert q_id == "AUS-2"
    assert "2021-13-13" in q_reason