-- ============================================================================
-- SkyPoints Global Loyalty Program - Local DuckDB DDL
-- ============================================================================

CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS analytics;

-- 1. RAW TABLES
CREATE TABLE IF NOT EXISTS raw.member_flat_file (
    record_type       VARCHAR,
    member_name       VARCHAR,
    member_id         VARCHAR,
    enrollment_date   VARCHAR,
    last_flight_date  VARCHAR,
    tier_code         VARCHAR,
    agent_name        VARCHAR,
    state             VARCHAR,
    country           VARCHAR,
    post_code         VARCHAR,
    dob               VARCHAR,
    is_active         VARCHAR,
    source_file       VARCHAR,
    load_timestamp    TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS raw.redemptions_json (
    raw_payload       JSON,
    source_file       VARCHAR,
    load_timestamp    TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- 2. STAGING TABLE
CREATE TABLE IF NOT EXISTS staging.members_staged (
    member_id         VARCHAR NOT NULL,
    member_name       VARCHAR NOT NULL,
    enrollment_date   DATE    NOT NULL,
    last_flight_date  DATE,
    tier_code         VARCHAR,
    agent_name        VARCHAR,
    state             VARCHAR,
    country_code      VARCHAR NOT NULL,
    post_code         VARCHAR,
    dob               DATE,
    is_active         VARCHAR,
    age               INTEGER,
    stale_member      BOOLEAN,
    source_file       VARCHAR,
    load_timestamp    TIMESTAMP NOT NULL
);

-- 3. QUARANTINE TABLE
CREATE TABLE IF NOT EXISTS staging.members_quarantine (
    member_id         VARCHAR,
    member_name       VARCHAR,
    raw_record        VARCHAR,
    rejection_reason  VARCHAR NOT NULL,
    source_file       VARCHAR,
    quarantined_at    TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- 4. COUNTRY-SPECIFIC TARGET TABLES
CREATE TABLE IF NOT EXISTS analytics.table_usa (
    member_id         VARCHAR PRIMARY KEY,
    member_name       VARCHAR NOT NULL,
    enrollment_date   DATE    NOT NULL,
    last_flight_date  DATE,
    tier_code         VARCHAR,
    agent_name        VARCHAR,
    state             VARCHAR,
    country_code      VARCHAR NOT NULL,
    post_code         VARCHAR,
    dob               DATE,
    is_active         VARCHAR,
    age               INTEGER,
    stale_member      BOOLEAN,
    updated_at        TIMESTAMP NOT NULL
);

CREATE TABLE IF NOT EXISTS analytics.table_ind AS SELECT * FROM analytics.table_usa WHERE 1=0;
CREATE TABLE IF NOT EXISTS analytics.table_aus AS SELECT * FROM analytics.table_usa WHERE 1=0;
CREATE TABLE IF NOT EXISTS analytics.table_can AS SELECT * FROM analytics.table_usa WHERE 1=0;
CREATE TABLE IF NOT EXISTS analytics.table_phl AS SELECT * FROM analytics.table_usa WHERE 1=0;

-- 5. FLATTENED REDEMPTION TRANSACTIONS
CREATE TABLE IF NOT EXISTS analytics.redemption_transactions (
    txn_id            VARCHAR PRIMARY KEY,
    member_id         VARCHAR NOT NULL,
    feed_date         DATE    NOT NULL,
    txn_date          DATE    NOT NULL,
    partner           VARCHAR NOT NULL,
    miles_redeemed    INTEGER NOT NULL,
    status            VARCHAR NOT NULL,
    loaded_at         TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);