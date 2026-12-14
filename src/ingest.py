"""
Raw ingestion and staging loader for SkyPoints flat files and regional country CSVs.
"""

import csv
import json
from datetime import date, datetime
from pathlib import Path
from typing import Any
import duckdb

from src.logger import get_logger
from src.validate import validate_and_transform_record

logger = get_logger(__name__)

# Date formats vary by source feed; define explicit parsers per source
FLAT_FILE_FORMATS = {
    "enrollment": ["%Y%m%d"],
    "flight": ["%Y%m%d"],
    "dob": ["%d%m%Y", "%m%d%Y", "%Y%m%d"],
}

CSV_FORMATS = {
    "AUS": {"enrollment": ["%Y-%m-%d"], "flight": ["%Y-%m-%d"], "dob": ["%Y-%m-%d"]},
    "IND": {"enrollment": ["%m/%d/%Y"], "flight": ["%m/%d/%Y"], "dob": ["%m/%d/%Y"]},
    "USA": {"enrollment": ["%m%d%Y"], "flight": ["%m%d%Y"], "dob": ["%m%d%Y"]},
}


def parse_flat_file(file_path: Path) -> list[dict[str, Any]]:
    """
    Parse a pipe-delimited SkyPoints member flat file.
    Skips header ('H') records and gracefully handles schema drift where
    Position 9 (Post Code) is omitted.
    """
    logger.info("Parsing flat file: %s", file_path)
    records = []
    now = datetime.now()

    with file_path.open("r", encoding="utf-8") as f:
        for line_num, line in enumerate(f, start=1):
            line = line.strip()
            if not line:
                continue

            parts = [p.strip() for p in line.strip("|").split("|")]
            if not parts or parts[0].upper() == "H":
                logger.debug("Skipping header row at line %d", line_num)
                continue
            if parts[0].upper() != "D":
                logger.warning("Skipping unrecognized record type '%s' at line %d", parts[0], line_num)
                continue

            # Sample flat file omits Post Code (11 tokens including 'D'); full spec has 12 tokens
            if len(parts) == 11:
                rec = {
                    "record_type": parts[0],
                    "member_name": parts[1],
                    "member_id": parts[2],
                    "enrollment_date": parts[3],
                    "last_flight_date": parts[4],
                    "tier_code": parts[5],
                    "agent_name": parts[6],
                    "state": parts[7],
                    "country": parts[8],
                    "post_code": None,
                    "dob": parts[9],
                    "is_active": parts[10],
                }
            else:
                rec = {
                    "record_type": parts[0],
                    "member_name": parts[1] if len(parts) > 1 else None,
                    "member_id": parts[2] if len(parts) > 2 else None,
                    "enrollment_date": parts[3] if len(parts) > 3 else None,
                    "last_flight_date": parts[4] if len(parts) > 4 else None,
                    "tier_code": parts[5] if len(parts) > 5 else None,
                    "agent_name": parts[6] if len(parts) > 6 else None,
                    "state": parts[7] if len(parts) > 7 else None,
                    "country": parts[8] if len(parts) > 8 else None,
                    "post_code": parts[9] if len(parts) > 9 else None,
                    "dob": parts[10] if len(parts) > 10 else None,
                    "is_active": parts[11] if len(parts) > 11 else None,
                }

            rec["source_file"] = file_path.name
            rec["load_timestamp"] = now
            records.append(rec)

    logger.info("Parsed %d detail records from %s", len(records), file_path.name)
    return records


def parse_country_csv(file_path: Path, country_code: str) -> list[dict[str, Any]]:
    """
    Parse a regional country CSV with heterogeneous column names into the
    canonical raw schema. Prefixes local IDs with country_code (e.g., AUS-1)
    to prevent cross-country primary key collisions.
    """
    logger.info("Parsing regional CSV: %s (country=%s)", file_path, country_code)
    records = []
    now = datetime.now()

    with file_path.open("r", encoding="utf-8-sig") as f:
        reader = csv.DictReader(f)
        for row in reader:
            raw_id = row.get("Unique ID") or row.get("ID")
            rec = {
                "record_type": "D",
                "member_name": row.get("Member Name") or row.get("Name"),
                "member_id": f"{country_code}-{raw_id.strip()}" if raw_id else None,
                "enrollment_date": row.get("Date of Enrollment") or row.get("EnrollmentDate"),
                "last_flight_date": (
                    row.get("Date of Flight") or row.get("Flight Date") or row.get("FlightDate")
                ),
                "tier_code": row.get("Tier Type") or row.get("TierCode"),
                "agent_name": None,
                "state": None,
                "country": country_code,
                "post_code": None,
                "dob": row.get("Date of Birth") or row.get("DOB"),
                "is_active": "A",
                "source_file": file_path.name,
                "load_timestamp": now,
            }
            records.append(rec)

    logger.info("Parsed %d records from %s", len(records), file_path.name)
    return records


def load_to_raw_and_stage(
    conn: duckdb.DuckDBPyConnection,
    records: list[dict[str, Any]],
    date_formats: dict[str, list[str]],
    as_of: date | None = None,
) -> dict[str, int]:
    """
    Load all parsed records into raw.member_flat_file, then route valid rows to
    staging.members_staged and invalid rows to staging.members_quarantine.
    """
    raw_rows = []
    staged_rows = []
    quarantine_rows = []

    for rec in records:
        raw_rows.append((
            rec["record_type"], rec["member_name"], rec["member_id"],
            rec["enrollment_date"], rec["last_flight_date"], rec["tier_code"],
            rec["agent_name"], rec["state"], rec["country"], rec["post_code"],
            rec["dob"], rec["is_active"], rec["source_file"], rec["load_timestamp"],
        ))

        cleaned, error = validate_and_transform_record(rec, date_formats, as_of=as_of)
        if error:
            quarantine_rows.append((
                rec.get("member_id"),
                rec.get("member_name"),
                json.dumps(rec, default=str),
                error,
                rec.get("source_file"),
                rec.get("load_timestamp"),
            ))
        else:
            staged_rows.append((
                cleaned["member_id"], cleaned["member_name"], cleaned["enrollment_date"],
                cleaned["last_flight_date"], cleaned["tier_code"], cleaned["agent_name"],
                cleaned["state"], cleaned["country_code"], cleaned["post_code"],
                cleaned["dob"], cleaned["is_active"], cleaned["age"],
                cleaned["stale_member"], cleaned["source_file"], cleaned["load_timestamp"],
            ))

    if raw_rows:
        conn.executemany(
            "INSERT INTO raw.member_flat_file VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            raw_rows,
        )
    if staged_rows:
        conn.executemany(
            "INSERT INTO staging.members_staged VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            staged_rows,
        )
    if quarantine_rows:
        conn.executemany(
            "INSERT INTO staging.members_quarantine VALUES (?, ?, ?, ?, ?, ?)",
            quarantine_rows,
        )

    summary = {"raw": len(raw_rows), "staged": len(staged_rows), "quarantined": len(quarantine_rows)}
    logger.info(
        "Batch load complete | raw=%d | staged=%d | quarantined=%d",
        summary["raw"],
        summary["staged"],
        summary["quarantined"],
    )
    return summary