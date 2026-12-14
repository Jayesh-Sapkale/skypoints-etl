"""
JSON redemption feed ingestion, flattening, idempotent upsert, and member-join
view creation for local DuckDB execution.
"""

import json
from datetime import datetime
from pathlib import Path
from typing import Any
import duckdb

from src.logger import get_logger
from src.validate import clean_str, parse_date_flexible

logger = get_logger(__name__)

VALID_STATUSES = {"COMPLETED", "PENDING", "FAILED", "CANCELLED"}


def load_and_flatten_redemptions(
    conn: duckdb.DuckDBPyConnection,
    json_path: Path,
) -> dict[str, int]:
    """
    Load raw JSON payloads into raw.redemptions_json, flatten nested redemptions
    into analytics.redemption_transactions (idempotent upsert by txn_id), and
    route malformed transactions to staging.members_quarantine.

    Returns:
        Summary dict with counts for raw_payloads, upserted_txns, and quarantined_txns.
    """
    logger.info("Loading JSON redemption feed from %s", json_path)
    raw_content = json.loads(json_path.read_text(encoding="utf-8"))

    # Support either a single JSON object or a list of objects
    payloads: list[dict[str, Any]] = (
        raw_content if isinstance(raw_content, list) else [raw_content]
    )

    now = datetime.now()
    valid_txns: list[tuple] = []
    quarantined: list[tuple] = []

    for payload in payloads:
        # 1. Persist raw JSON payload for full auditability
        conn.execute(
            "INSERT INTO raw.redemptions_json VALUES (?, ?, ?)",
            [json.dumps(payload), json_path.name, now],
        )

        # Handle both "member id" (with space, per sample) and "member_id"
        member_id = clean_str(payload.get("member id") or payload.get("member_id"))
        feed_date = parse_date_flexible(payload.get("feed_date"), ["%Y%m%d", "%Y-%m-%d"])
        redemptions = payload.get("redemptions") or []

        for txn in redemptions:
            errors: list[str] = []
            txn_id = clean_str(txn.get("txn_id"))
            txn_date = parse_date_flexible(txn.get("txn_date"), ["%Y%m%d", "%Y-%m-%d"])
            partner = clean_str(txn.get("partner"))
            status = clean_str(txn.get("status"))
            miles = txn.get("miles_redeemed")

            if not txn_id:
                errors.append("Missing mandatory field: txn_id")
            if not member_id:
                errors.append("Missing mandatory field: member_id")
            if not feed_date:
                errors.append(f"Invalid or missing feed_date: {payload.get('feed_date')}")
            if not txn_date:
                errors.append(f"Invalid or missing txn_date: {txn.get('txn_date')}")
            if not partner:
                errors.append("Missing mandatory field: partner")
            if miles is None or not isinstance(miles, (int, float)) or miles <= 0:
                errors.append(f"Invalid miles_redeemed: {miles}")
            if not status or status.upper() not in VALID_STATUSES:
                errors.append(f"Invalid status: {status}")

            if errors:
                reason = "; ".join(errors)
                logger.warning(
                    "Quarantining redemption txn | txn_id=%s | member_id=%s | reason=%s",
                    txn_id,
                    member_id,
                    reason,
                )
                quarantined.append((
                    member_id,
                    txn_id,
                    json.dumps(txn),
                    reason,
                    json_path.name,
                    now,
                ))
            else:
                valid_txns.append((
                    txn_id,
                    member_id,
                    feed_date,
                    txn_date,
                    partner,
                    int(miles),
                    status.upper(),
                    now,
                ))

    # 2. Idempotent upsert into analytics.redemption_transactions
    conn.execute("BEGIN TRANSACTION")
    try:
        for row in valid_txns:
            txn_id = row[0]
            conn.execute(
                "DELETE FROM analytics.redemption_transactions WHERE txn_id = ?",
                [txn_id],
            )
            conn.execute(
                "INSERT INTO analytics.redemption_transactions VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                row,
            )

        if quarantined:
            conn.executemany(
                "INSERT INTO staging.members_quarantine VALUES (?, ?, ?, ?, ?, ?)",
                quarantined,
            )
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        logger.exception("Failed to upsert redemption transactions; rolled back.")
        raise

    summary = {
        "raw_payloads": len(payloads),
        "upserted_txns": len(valid_txns),
        "quarantined_txns": len(quarantined),
    }
    logger.info("Redemption load complete | %s", summary)
    return summary


def create_member_redemption_views(conn: duckdb.DuckDBPyConnection) -> None:
    """
    Create unified member view across all country tables and join redemptions
    back to member profiles using a LEFT JOIN on member_id.
    """
    logger.info("Creating analytics.vw_all_members and analytics.vw_member_redemptions views.")
    conn.execute(
        """
        CREATE OR REPLACE VIEW analytics.vw_all_members AS
        SELECT * FROM analytics.table_usa
        UNION ALL SELECT * FROM analytics.table_ind
        UNION ALL SELECT * FROM analytics.table_aus
        UNION ALL SELECT * FROM analytics.table_can
        UNION ALL SELECT * FROM analytics.table_phl
        """
    )
    conn.execute(
        """
        CREATE OR REPLACE VIEW analytics.vw_member_redemptions AS
        SELECT
            r.txn_id,
            r.member_id,
            m.member_name,
            m.country_code,
            m.tier_code,
            m.stale_member,
            r.feed_date,
            r.txn_date,
            r.partner,
            r.miles_redeemed,
            r.status
        FROM analytics.redemption_transactions r
        LEFT JOIN analytics.vw_all_members m
            ON r.member_id = m.member_id
        """
    )