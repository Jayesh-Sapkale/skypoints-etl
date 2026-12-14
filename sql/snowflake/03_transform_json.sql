-- ============================================================================
-- SkyPoints - JSON Redemption Flattening & Member Join (Snowflake Production)
-- Uses LATERAL FLATTEN on VARIANT and MERGE for idempotent txn_id upserts.
-- ============================================================================

-- 1. Flatten and upsert redemption transactions
MERGE INTO analytics.redemption_transactions AS tgt
USING (
    SELECT
        r.value:txn_id::VARCHAR                     AS txn_id,
        COALESCE(
            raw_payload:"member id"::VARCHAR,
            raw_payload:member_id::VARCHAR
        )                                           AS member_id,
        TO_DATE(raw_payload:feed_date::VARCHAR, 'YYYYMMDD') AS feed_date,
        TO_DATE(r.value:txn_date::VARCHAR, 'YYYYMMDD')      AS txn_date,
        r.value:partner::VARCHAR                    AS partner,
        r.value:miles_redeemed::INT                 AS miles_redeemed,
        UPPER(r.value:status::VARCHAR)              AS status,
        load_timestamp                              AS loaded_at
    FROM raw.redemptions_json,
         LATERAL FLATTEN(input => raw_payload:redemptions) r
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY r.value:txn_id::VARCHAR
        ORDER BY TO_DATE(raw_payload:feed_date::VARCHAR, 'YYYYMMDD') DESC, load_timestamp DESC
    ) = 1
) AS src
ON tgt.txn_id = src.txn_id
WHEN MATCHED AND src.feed_date >= tgt.feed_date THEN UPDATE SET
    tgt.status         = src.status,
    tgt.miles_redeemed = src.miles_redeemed,
    tgt.feed_date      = src.feed_date,
    tgt.loaded_at      = src.loaded_at
WHEN NOT MATCHED THEN INSERT (
    txn_id, member_id, feed_date, txn_date, partner, miles_redeemed, status, loaded_at
) VALUES (
    src.txn_id, src.member_id, src.feed_date, src.txn_date,
    src.partner, src.miles_redeemed, src.status, src.loaded_at
);

-- 2. Unified Member View across country-specific tables
CREATE OR REPLACE VIEW analytics.vw_all_members AS
SELECT * FROM analytics.table_usa
UNION ALL SELECT * FROM analytics.table_ind
UNION ALL SELECT * FROM analytics.table_aus
UNION ALL SELECT * FROM analytics.table_can
UNION ALL SELECT * FROM analytics.table_phl;

-- 3. Member-Redemption Join View (LEFT JOIN preserves orphaned txns for audit)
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
    ON r.member_id = m.member_id;