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

## Automation and quality

- **Refresh job as code.** `databricks.yml` and `resources/uk_property_refresh.yml` define a Databricks Asset Bundle with one job: bronze, then silver (Price Paid and HPI in parallel), then gold. It runs on serverless compute. Deploy and run with `databricks bundle deploy` and `databricks bundle run uk_property_refresh`.
- **Job-safe notebooks.** Notebooks never drop tables or checkpoints. Destructive rebuilds live in `00_reset_rebuild` and need a typed confirmation.
- **Reconciliation gate.** The gold task fails if gold sales differ from non-deleted silver rows.
- **dbt layer.** `dbt_project/` rebuilds the gold models with a seed, a macro and tests (not-null, accepted values, grain uniqueness, join coverage, reconciliation). Output matches the notebook build exactly.
- **CI.** GitHub Actions runs ruff, pytest (extractor logic and the source config) and `dbt parse` on every push.
- **Not automated yet.** Extraction runs from a laptop with a browser login, because Databricks Free Edition restricts outbound internet from jobs. Scheduling and GitHub-triggered deployment are not set up.