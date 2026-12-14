"""
Tests for JSON redemption flattening, idempotent upserts, and member joins (Milestone 4).
"""

import json
from pathlib import Path
import pytest

from src.db import get_connection, init_db
from src.ingest import FLAT_FILE_FORMATS, load_to_raw_and_stage, parse_flat_file
from src.transform_country import split_members_by_country
from src.transform_json import (
    create_member_redemption_views,
    load_and_flatten_redemptions,
)


@pytest.fixture
def db_conn():
    conn = get_connection(":memory:")
    init_db(conn)
    # Seed members into country tables so join view has matching profiles
    records = parse_flat_file(Path("data/raw/members_sample.txt"))
    load_to_raw_and_stage(conn, records, FLAT_FILE_FORMATS)
    split_members_by_country(conn)
    yield conn
    conn.close()


def test_flatten_redemptions_and_join_to_member(db_conn):
    summary = load_and_flatten_redemptions(db_conn, Path("data/raw/redemptions_sample.json"))
    assert summary == {"raw_payloads": 1, "upserted_txns": 2, "quarantined_txns": 0}

    create_member_redemption_views(db_conn)

    rows = db_conn.execute(
        """
        SELECT txn_id, member_name, country_code, partner, miles_redeemed, status
        FROM analytics.vw_member_redemptions
        ORDER BY txn_id
        """
    ).fetchall()

    assert len(rows) == 2
    assert rows[0] == ("RX10091", "Elena", "USA", "AeroLink", 12000, "COMPLETED")
    assert rows[1] == ("RX10092", "Elena", "USA", "SkyPoints", 5000, "PENDING")


def test_redemption_upsert_updates_status_and_quarantines_invalid(db_conn, tmp_path):
    # First load: RX10092 is PENDING
    load_and_flatten_redemptions(db_conn, Path("data/raw/redemptions_sample.json"))

    # Second load: RX10092 transitions to COMPLETED, plus one invalid txn (negative miles)
    day2_file = tmp_path / "redemptions_day2.json"
    day2_file.write_text(
        json.dumps([
            {
                "member id": "223457",
                "feed_date": "20240116",
                "redemptions": [
                    {
                        "txn_id": "RX10092",
                        "txn_date": "20240113",
                        "partner": "SkyPoints",
                        "miles_redeemed": 5000,
                        "status": "COMPLETED",
                    },
                    {
                        "txn_id": "RX_BAD",
                        "txn_date": "20240116",
                        "partner": "AeroLink",
                        "miles_redeemed": -100,
                        "status": "COMPLETED",
                    },
                ],
            }
        ]),
        encoding="utf-8",
    )

    summary = load_and_flatten_redemptions(db_conn, day2_file)
    assert summary == {"raw_payloads": 1, "upserted_txns": 1, "quarantined_txns": 1}

    # Verify RX10092 was updated in place (no duplicate)
    status = db_conn.execute(
        "SELECT status FROM analytics.redemption_transactions WHERE txn_id = 'RX10092'"
    ).fetchone()[0]
    assert status == "COMPLETED"
    assert db_conn.execute("SELECT COUNT(*) FROM analytics.redemption_transactions").fetchone()[0] == 2