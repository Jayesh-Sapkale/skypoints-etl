-- ============================================================================
-- SkyPoints Global Loyalty Program - Production Snowflake DDL
-- Designed for billion-row daily ingestion (Flat File + Partner JSON Feed)
-- ============================================================================

CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS analytics;

-- 1. RAW / LANDING TABLES (All VARCHAR / VARIANT to prevent load failures)
CREATE OR REPLACE TRANSIENT TABLE raw.member_flat_file (
    record_type       VARCHAR(1),
    member_name       VARCHAR(255),
    member_id         VARCHAR(18),
    enrollment_date   VARCHAR(20),
    last_flight_date  VARCHAR(20),
    tier_code         VARCHAR(10),
    agent_name        VARCHAR(255),
    state             VARCHAR(10),
    country           VARCHAR(10),
    post_code         VARCHAR(10),       -- Spec position 9 (nullable; omitted in some feeds)
    dob               VARCHAR(20),       -- Kept as VARCHAR to preserve leading zeros (e.g., 03051985)
    is_active         VARCHAR(5),
    source_file       VARCHAR(255),
    load_timestamp    TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
)
CLUSTER BY (CAST(load_timestamp AS DATE), member_id);

CREATE OR REPLACE TRANSIENT TABLE raw.redemptions_json (
    raw_payload       VARIANT,           -- Native semi-structured JSON storage
    source_file       VARCHAR(255),
    load_timestamp    TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
)
CLUSTER BY (CAST(load_timestamp AS DATE));

-- 2. STAGING TABLE (Cleaned, typed, enriched with derived columns)
CREATE OR REPLACE TRANSIENT TABLE staging.members_staged (
    member_id         VARCHAR(18)  NOT NULL,
    member_name       VARCHAR(255) NOT NULL,
    enrollment_date   DATE         NOT NULL,
    last_flight_date  DATE,
    tier_code         VARCHAR(5),
    agent_name        VARCHAR(255),
    state             VARCHAR(5),
    country_code      VARCHAR(3)   NOT NULL,  -- Standardized ISO-3 (USA, IND, AUS, CAN, PHL)
    post_code         VARCHAR(10),
    dob               DATE,
    is_active         CHAR(1),
    age               INT,                    -- Derived: DATEDIFF(year, dob, CURRENT_DATE) adjusted
    stale_member      BOOLEAN,                -- Derived: DATEDIFF(day, last_flight_date, CURRENT_DATE) > 90
    source_file       VARCHAR(255),
    load_timestamp    TIMESTAMP_NTZ NOT NULL
)
CLUSTER BY (country_code, member_id);

-- 3. QUARANTINE / DEAD-LETTER TABLE (Captures validation failures)
CREATE OR REPLACE TABLE staging.members_quarantine (
    member_id         VARCHAR(50),
    member_name       VARCHAR(255),
    raw_record        VARIANT,
    rejection_reason  VARCHAR(500) NOT NULL,
    source_file       VARCHAR(255),
    quarantined_at    TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- 4. COUNTRY-SPECIFIC TARGET TABLES
-- Template replicated per country (USA, IND, AUS, CAN, PHL)
CREATE OR REPLACE TABLE analytics.table_usa (
    member_id         VARCHAR(18)  PRIMARY KEY,
    member_name       VARCHAR(255) NOT NULL,
    enrollment_date   DATE         NOT NULL,
    last_flight_date  DATE,
    tier_code         VARCHAR(5),
    agent_name        VARCHAR(255),
    state             VARCHAR(5),
    country_code      VARCHAR(3)   NOT NULL,
    post_code         VARCHAR(10),
    dob               DATE,
    is_active         CHAR(1),
    age               INT,
    stale_member      BOOLEAN,
    updated_at        TIMESTAMP_NTZ NOT NULL
)
CLUSTER BY (member_id);

CREATE OR REPLACE TABLE analytics.table_ind LIKE analytics.table_usa;
CREATE OR REPLACE TABLE analytics.table_aus LIKE analytics.table_usa;
CREATE OR REPLACE TABLE analytics.table_can LIKE analytics.table_usa;
CREATE OR REPLACE TABLE analytics.table_phl LIKE analytics.table_usa;

-- 5. FLATTENED REDEMPTION TRANSACTIONS TARGET TABLE
CREATE OR REPLACE TABLE analytics.redemption_transactions (
    txn_id            VARCHAR(50)  PRIMARY KEY,
    member_id         VARCHAR(18)  NOT NULL,
    feed_date         DATE         NOT NULL,
    txn_date          DATE         NOT NULL,
    partner           VARCHAR(100) NOT NULL,
    miles_redeemed    INT          NOT NULL,
    status            VARCHAR(20)  NOT NULL,
    loaded_at         TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
)
CLUSTER BY (txn_date, member_id);