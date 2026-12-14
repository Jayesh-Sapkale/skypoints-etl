"""
End-to-end live demo runner for the SkyPoints Global Loyalty ETL Pipeline.

Executes:
1. Database & schema initialization (DuckDB)
2. Raw -> Staging + Quarantine ingestion (Flat File + Regional CSVs)
3. Country-split transformation with 'latest record wins' rule
4. Partner JSON redemption flattening & member-profile join views
5. Summary report printed to stdout for live demonstration
"""

from pathlib import Path
from src.db import DB_PATH, get_connection, init_db
from src.ingest import (
    CSV_FORMATS,
    FLAT_FILE_FORMATS,
    load_to_raw_and_stage,
    parse_country_csv,
    parse_flat_file,
)
from src.logger import get_logger
from src.transform_country import COUNTRY_TABLES, split_members_by_country
from src.transform_json import (
    create_member_redemption_views,
    load_and_flatten_redemptions,
)

logger = get_logger("skypoints.main")

DATA_DIR = Path("data/raw")


def run_pipeline() -> None:
    """Execute the full SkyPoints ETL pipeline from raw files to analytics tables."""
    # Start fresh for reproducible live demos
    if DB_PATH.exists():
        DB_PATH.unlink()
        logger.info("Removed previous local database %s for a clean demo run.", DB_PATH)

    conn = get_connection(DB_PATH)
    try:
        init_db(conn)

        # 1. Ingest pipe-delimited global flat file
        flat_file = DATA_DIR / "members_sample.txt"
        flat_records = parse_flat_file(flat_file)
        load_to_raw_and_stage(conn, flat_records, FLAT_FILE_FORMATS)

        # 2. Ingest regional country CSVs (if present)
        regional_files = [
            ("AUS", DATA_DIR / "AUS(Sheet1).csv"),
            ("IND", DATA_DIR / "IND(in).csv"),
            ("USA", DATA_DIR / "USA(in).csv"),
        ]
        for country_code, csv_path in regional_files:
            if csv_path.exists():
                csv_records = parse_country_csv(csv_path, country_code)
                load_to_raw_and_stage(conn, csv_records, CSV_FORMATS[country_code])
            else:
                logger.warning("Regional CSV not found, skipping: %s", csv_path)

        # 3. Split members into per-country tables ('latest record wins')
        country_counts = split_members_by_country(conn)

        # 4. Flatten JSON redemption feed & build unified member-redemption views
        json_file = DATA_DIR / "redemptions_sample.json"
        load_and_flatten_redemptions(conn, json_file)
        create_member_redemption_views(conn)

        # 5. Print demo summary
        print("\n" + "=" * 65)
        print("SKYPOINTS ETL PIPELINE - LIVE DEMO SUMMARY")
        print("=" * 65)

        print("\n1. Country Target Table Counts:")
        for code, table_name in COUNTRY_TABLES.items():
            print(f"   - {table_name:<22}: {country_counts[code]} member(s)")

        print("\n2. Quarantined Records (Data Quality Failures):")
        quarantined = conn.execute(
            "SELECT member_id, source_file, rejection_reason FROM staging.members_quarantine"
        ).fetchall()
        if quarantined:
            for q_id, src, reason in quarantined:
                print(f"   - [{src}] member_id={q_id} -> {reason}")
        else:
            print("   - None")

        print("\n3. Joined Member Redemptions (analytics.vw_member_redemptions):")
        redemptions = conn.execute(
            """
            SELECT txn_id, member_id, member_name, country_code, partner, miles_redeemed, status
            FROM analytics.vw_member_redemptions
            ORDER BY txn_id
            """
        ).fetchall()
        for row in redemptions:
            print(
                f"   - {row[0]} | member={row[1]} ({row[2]}, {row[3]}) | "
                f"partner={row[4]} | miles={row[5]} | status={row[6]}"
            )
        print("=" * 65 + "\n")

    finally:
        conn.close()
        logger.info("Pipeline run finished and database connection closed.")


if __name__ == "__main__":
    run_pipeline()