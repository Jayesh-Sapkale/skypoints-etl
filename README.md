# SkyPoints Global Airline Loyalty — ETL Pipeline

Production-oriented Data Engineering solution for the **SkyPoints** loyalty program. It ingests daily member flat files, heterogeneous regional CSVs, and partner airline JSON redemption feeds into a Medallion architecture with data quality quarantine, atomic country-split routing, and flattened redemption analytics.

## Architecture Overview

```text
Raw Feeds (Flat File, Regional CSVs, Partner JSON)
        │
        ▼
[ RAW LAYER ]        Immutable landing (all VARCHAR / VARIANT — never breaks on bad data)
        │
        ▼
[ VALIDATION ] ────► [ QUARANTINE ]  (staging.members_quarantine with rejection_reason)
        │
        ▼
[ STAGING LAYER ]    Typed, normalized ISO-3 country, derived Age & Stale_Member (>90d)
        │
        ▼
[ ANALYTICS LAYER ]  Per-country tables (table_usa, table_ind, table_aus, table_can, table_phl)
                     + Flattened redemption_transactions + vw_member_redemptions
```

# 1. Activate virtual environment & install dependencies

python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt

# 2. Run the full test suite

python -m pytest -v

# 3. Run the end-to-end live demo

python main.py
