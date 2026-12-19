# UK Property Market Lakehouse

![CI](https://github.com/Olayemi-Ajayi/uk-property-lakehouse/actions/workflows/ci.yml/badge.svg)

Incremental lakehouse pipeline on Databricks (Free Edition) built on HM Land Registry
Price Paid Data: Python extractor, Auto Loader bronze layer, silver layer with data quality,
quarantine, soft deletes and delete tombstones.

## Architecture

Land Registry (HTTP) -> extractor (Python, OAuth login) -> Unity Catalog Volume (landing)
-> Auto Loader -> bronze_ppd -> silver_ppd (+ quarantine_ppd, silver_ppd_deletes)

## Results

| Table | Rows |
|---|---|
| bronze_ppd | ~1.1M (monthly change feed + 2025 yearly file) |
| silver_ppd | 1,085,447 (one row per transaction, no duplicates) |
| quarantine_ppd | 0 |
| silver_ppd_deletes | 1,408 |
| silver rows with dq warnings | 2,742 (missing postcode) |

## Design decisions

1. **All-string bronze.** Ingestion never fails on dirty data; typing happens in silver with try_cast.
2. **Soft deletes plus a tombstone table.** Monthly deletes are recorded even when silver has no matching row, so a late or replayed file cannot resurrect a deleted sale. Verified with a test.
3. **Missing postcode is a warning, not a rejection.** A sale without a postcode is still a valid sale. Rows keep a dq_warnings array. Quarantine is reserved for unusable rows (bad ID, price, date or property type).
4. **Source precedence.** On the same load date the monthly change feed beats the yearly snapshot; older loads never overwrite newer rows.
5. **Rebuildable.** Silver can be dropped and rebuilt from bronze at any time.
6. **No tokens.** The extractor authenticates through the Databricks CLI browser login (OAuth).

## How to run

1. Create the schema and Volume: workspace.property.landing
2. `databricks auth login --host <workspace-url>`
3. `python extractor/extract.py --source ppd_monthly` (and `ppd_yearly --years 2025`)
4. Run notebooks/01_bronze_ppd, then notebooks/02_silver_ppd

## Data

Contains HM Land Registry data (c) Crown copyright and database right.
Licensed under the Open Government Licence v3.0.
