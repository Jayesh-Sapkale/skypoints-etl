"""
Country-split transformation with 'latest record wins' deduplication and
atomic cross-country relocation handling for DuckDB.
"""

import duckdb
from src.logger import get_logger

logger = get_logger(__name__)

# Maps standardized ISO-3 country codes to their target analytics tables
COUNTRY_TABLES = {
    "USA": "analytics.table_usa",
    "IND": "analytics.table_ind",
    "AUS": "analytics.table_aus",
    "CAN": "analytics.table_can",
    "PHL": "analytics.table_phl",
}


def split_members_by_country(conn: duckdb.DuckDBPyConnection) -> dict[str, int]:
    """
    Deduplicate staging.members_staged using 'latest record wins', remove relocated
    members from their previous country tables, and upsert into current country tables.

    Returns:
        Dictionary mapping each country_code to its final row count.
    """
    logger.info("Starting country-split transformation with 'latest record wins' rule.")

    conn.execute("BEGIN TRANSACTION")
    try:
        # 1. Deduplicate staging: latest load_timestamp (then flight_date, enrollment_date) wins
        conn.execute(
            """
            CREATE OR REPLACE TEMP TABLE latest_members AS
            SELECT
                member_id,
                member_name,
                enrollment_date,
                last_flight_date,
                tier_code,
                agent_name,
                state,
                country_code,
                post_code,
                dob,
                is_active,
                age,
                stale_member,
                load_timestamp AS updated_at
            FROM (
                SELECT
                    *,
                    ROW_NUMBER() OVER (
                        PARTITION BY member_id
                        ORDER BY load_timestamp DESC, last_flight_date DESC NULLS LAST, enrollment_date DESC
                    ) AS rn
                FROM staging.members_staged
            )
            WHERE rn = 1
            """
        )

        # 2. For each country table: remove relocated members, then upsert current members
        counts: dict[str, int] = {}
        for country_code, table_name in COUNTRY_TABLES.items():
            # Remove members who moved away from this country
            relocated = conn.execute(
                f"""
                DELETE FROM {table_name}
                WHERE member_id IN (
                    SELECT member_id FROM latest_members WHERE country_code <> ?
                )
                """,
                [country_code],
            ).fetchone()

            # Upsert members whose latest country matches this table
            # (Delete-then-insert inside transaction ensures idempotent upsert across all DuckDB versions)
            conn.execute(
                f"""
                DELETE FROM {table_name}
                WHERE member_id IN (
                    SELECT member_id FROM latest_members WHERE country_code = ?
                )
                """,
                [country_code],
            )
            conn.execute(
                f"""
                INSERT INTO {table_name}
                SELECT * FROM latest_members WHERE country_code = ?
                """,
                [country_code],
            )

            count = conn.execute(f"SELECT COUNT(*) FROM {table_name}").fetchone()[0]
            counts[country_code] = count
            logger.info("Updated %s | total_members=%d", table_name, count)

        conn.execute("COMMIT")
        logger.info("Country-split transformation committed successfully: %s", counts)
        return counts

    except Exception:
        conn.execute("ROLLBACK")
        logger.exception("Country-split transformation failed; rolled back transaction.")
        raise