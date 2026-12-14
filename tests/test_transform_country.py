"""
Tests for country-split transformation, deduplication, and cross-country moves (Milestone 3).
"""

from datetime import datetime, timedelta
from pathlib import Path
import pytest

from src.db import get_connection, init_db
from src.ingest import FLAT_FILE_FORMATS, load_to_raw_and_stage, parse_flat_file
from src.transform_country import split_members_by_country


@pytest.fixture
def db_conn():
    conn = get_connection(":memory:")
    init_db(conn)
    yield conn
    conn.close()


def test_initial_country_split_routes_all_five_countries(db_conn):
    records = parse_flat_file(Path("data/raw/members_sample.txt"))
    load_to_raw_and_stage(db_conn, records, FLAT_FILE_FORMATS)

    counts = split_members_by_country(db_conn)
    assert counts == {"USA": 1, "IND": 1, "AUS": 1, "CAN": 1, "PHL": 1}


def test_latest_record_wins_when_member_moves_country(db_conn):
    # Batch 1: Elena (223457) is in USA
    t1 = datetime(2024, 1, 10, 10, 0, 0)
    batch1 = parse_flat_file(Path("data/raw/members_sample.txt"))
    for r in batch1:
        r["load_timestamp"] = t1
    load_to_raw_and_stage(db_conn, batch1, FLAT_FILE_FORMATS)
    split_members_by_country(db_conn)

    assert db_conn.execute(
        "SELECT COUNT(*) FROM analytics.table_usa WHERE member_id = '223457'"
    ).fetchone()[0] == 1

    # Batch 2: Elena (223457) moves from USA -> IND and upgrades to PLT
    t2 = t1 + timedelta(days=5)
    relocated_elena = [{
        "record_type": "D",
        "member_name": "Elena",
        "member_id": "223457",
        "enrollment_date": "20101012",
        "last_flight_date": "20240112",
        "tier_code": "PLT",
        "agent_name": "Sam",
        "state": "MH",
        "country": "IND",
        "post_code": None,
        "dob": "03051985",
        "is_active": "A",
        "source_file": "members_day2.txt",
        "load_timestamp": t2,
    }]
    load_to_raw_and_stage(db_conn, relocated_elena, FLAT_FILE_FORMATS)
    counts = split_members_by_country(db_conn)

    # Elena must be gone from USA and present in IND with updated tier PLT
    assert counts["USA"] == 0
    assert counts["IND"] == 2
    tier, state = db_conn.execute(
        "SELECT tier_code, state FROM analytics.table_ind WHERE member_id = '223457'"
    ).fetchone()
    assert tier == "PLT"
    assert state == "MH"