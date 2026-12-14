-- ============================================================================
-- SkyPoints - Country Split & "Latest Record Wins" (Snowflake Production SQL)
-- Executed inside a transaction to guarantee atomic cross-country moves.
-- ============================================================================

BEGIN TRANSACTION;

-- 1. Deduplicate staging so only the latest record per member_id survives
CREATE OR REPLACE TEMPORARY TABLE staging.latest_members AS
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
FROM staging.members_staged
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY member_id
    ORDER BY load_timestamp DESC, last_flight_date DESC NULLS LAST, enrollment_date DESC
) = 1;

-- 2. Remove relocated members from their old country tables
--    (Repeat for each target country table; in production, driven by a Snowflake Scripting loop or dbt macro)
DELETE FROM analytics.table_usa t
USING staging.latest_members s
WHERE t.member_id = s.member_id AND s.country_code <> 'USA';

DELETE FROM analytics.table_ind t
USING staging.latest_members s
WHERE t.member_id = s.member_id AND s.country_code <> 'IND';

DELETE FROM analytics.table_aus t
USING staging.latest_members s
WHERE t.member_id = s.member_id AND s.country_code <> 'AUS';

DELETE FROM analytics.table_can t
USING staging.latest_members s
WHERE t.member_id = s.member_id AND s.country_code <> 'CAN';

DELETE FROM analytics.table_phl t
USING staging.latest_members s
WHERE t.member_id = s.member_id AND s.country_code <> 'PHL';

-- 3. Upsert latest records into their current country table (shown for USA; repeat per country)
MERGE INTO analytics.table_usa AS tgt
USING (SELECT * FROM staging.latest_members WHERE country_code = 'USA') AS src
ON tgt.member_id = src.member_id
WHEN MATCHED AND src.updated_at >= tgt.updated_at THEN UPDATE SET
    tgt.member_name      = src.member_name,
    tgt.enrollment_date  = src.enrollment_date,
    tgt.last_flight_date = src.last_flight_date,
    tgt.tier_code        = src.tier_code,
    tgt.agent_name       = src.agent_name,
    tgt.state            = src.state,
    tgt.country_code     = src.country_code,
    tgt.post_code        = src.post_code,
    tgt.dob              = src.dob,
    tgt.is_active        = src.is_active,
    tgt.age              = src.age,
    tgt.stale_member     = src.stale_member,
    tgt.updated_at       = src.updated_at
WHEN NOT MATCHED THEN INSERT (
    member_id, member_name, enrollment_date, last_flight_date, tier_code,
    agent_name, state, country_code, post_code, dob, is_active,
    age, stale_member, updated_at
) VALUES (
    src.member_id, src.member_name, src.enrollment_date, src.last_flight_date, src.tier_code,
    src.agent_name, src.state, src.country_code, src.post_code, src.dob, src.is_active,
    src.age, src.stale_member, src.updated_at
);

COMMIT;