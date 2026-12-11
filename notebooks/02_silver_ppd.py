# Databricks notebook source
from pyspark.sql import functions as F, Window

CATALOG, SCHEMA = "workspace", "property"
LANDING = f"/Volumes/{CATALOG}/{SCHEMA}/landing"
BRONZE = f"{CATALOG}.{SCHEMA}.bronze_ppd"
SILVER = f"{CATALOG}.{SCHEMA}.silver_ppd"
QUARANTINE = f"{CATALOG}.{SCHEMA}.quarantine_ppd"
TOMBSTONES = f"{CATALOG}.{SCHEMA}.silver_ppd_deletes"
CHECKPOINT = f"{LANDING}/_checkpoints/silver_ppd"

DATA_COLS = [
    "transaction_id", "price", "date_of_transfer", "transfer_date", "postcode",
    "outward_code", "property_type", "is_new_build", "tenure", "paon", "saon",
    "street", "locality", "town_city", "district", "county", "ppd_category",
    "dq_warnings", "_source_name", "_load_date", "_updated_at",
]

# Hard rules: a failure sends the row to quarantine.
RULES = {
    "has_transaction_id":  "txn_id IS NOT NULL AND txn_id <> ''",
    "price_positive":      "price_n > 0",
    "valid_date":          "transfer_ts IS NOT NULL",
    "property_type_known": "property_type IN ('D','S','T','F','O')",
}
# Soft rules: a failure keeps the row in silver and records a warning on it.
WARNINGS = {
    "postcode_present": "postcode_c IS NOT NULL AND length(postcode_c) > 0",
}

# COMMAND ----------

# Rebuild from bronze: drop old outputs and the stream checkpoint.
for t in (SILVER, QUARANTINE, TOMBSTONES, f"{SILVER}_test", f"{TOMBSTONES}_test"):
    spark.sql(f"DROP TABLE IF EXISTS {t}")
dbutils.fs.rm(CHECKPOINT, True)

spark.sql(f"""
CREATE TABLE {SILVER} (
  transaction_id STRING, price BIGINT, date_of_transfer TIMESTAMP, transfer_date DATE,
  postcode STRING, outward_code STRING, property_type STRING, is_new_build BOOLEAN,
  tenure STRING, paon STRING, saon STRING, street STRING, locality STRING,
  town_city STRING, district STRING, county STRING, ppd_category STRING,
  dq_warnings ARRAY<STRING>, is_deleted BOOLEAN, deleted_at TIMESTAMP,
  _source_name STRING, _load_date STRING, _updated_at TIMESTAMP
)""")

spark.sql(f"""
CREATE TABLE {QUARANTINE} (
  transaction_id STRING, price STRING, date_of_transfer STRING, postcode STRING,
  property_type STRING, old_new STRING, duration STRING, paon STRING, saon STRING,
  street STRING, locality STRING, town_city STRING, district STRING, county STRING,
  ppd_category STRING, record_status STRING, _source_file STRING, _source_name STRING,
  _load_date STRING, _ingested_at TIMESTAMP, failed_rules ARRAY<STRING>,
  _quarantined_at TIMESTAMP
)""")

# One row per deleted transaction: the latest delete we have ever seen for it.
spark.sql(f"""
CREATE TABLE {TOMBSTONES} (
  transaction_id STRING, deleted_load_date STRING,
  deleted_ingested_at TIMESTAMP, _source_name STRING
)""")

# COMMAND ----------

def process_batch(batch_df, batch_id):
    spark_s = batch_df.sparkSession

    # 1. Parse (try_* functions return NULL instead of failing under ANSI mode).
    parsed = (
        batch_df
        .withColumn("txn_id", F.regexp_replace(F.trim("transaction_id"), r"[{}]", ""))
        .withColumn("price_n", F.expr("try_cast(price AS BIGINT)"))
        .withColumn("transfer_ts", F.expr("try_to_timestamp(date_of_transfer, 'yyyy-MM-dd HH:mm')"))
        .withColumn("postcode_c", F.upper(F.trim("postcode")))
    )

    # 2. Hard rules -> failed_rules (quarantine). Soft rules -> dq_warnings (kept).
    def failures(rules):
        arr = F.array(*[F.when(~F.coalesce(F.expr(e), F.lit(False)), F.lit(n)) for n, e in rules.items()])
        return F.filter(arr, lambda x: x.isNotNull())

    checked = (parsed
               .withColumn("failed_rules", failures(RULES))
               .withColumn("dq_warnings", failures(WARNINGS)))

    # Deleted records only need a transaction id; everything else must pass the hard rules.
    is_good = (
        ((F.col("record_status") == "D") & F.expr(RULES["has_transaction_id"]))
        | (F.size("failed_rules") == 0)
    )

    # 3. Quarantine unusable rows with their reasons.
    (checked.filter(~is_good)
        .select("transaction_id", "price", "date_of_transfer", "postcode", "property_type",
                "old_new", "duration", "paon", "saon", "street", "locality", "town_city",
                "district", "county", "ppd_category", "record_status", "_source_file",
                "_source_name", "_load_date", "_ingested_at", "failed_rules",
                F.current_timestamp().alias("_quarantined_at"))
        .write.mode("append").saveAsTable(QUARANTINE))

    # 4. One record per transaction: newest load date, monthly feed over yearly
    #    snapshot on a tie, then latest ingestion.
    w = Window.partitionBy("txn_id").orderBy(
        F.col("_load_date").desc(),
        F.when(F.col("_source_name") == "ppd_monthly", 1).otherwise(0).desc(),
        F.col("_ingested_at").desc(),
    )
    latest = checked.filter(is_good).withColumn("_rn", F.row_number().over(w)).filter("_rn = 1")

    # 5. Record every delete in the tombstone table, whether or not silver has the row.
    (latest.filter("record_status = 'D'")
        .select(F.col("txn_id").alias("transaction_id"),
                F.col("_load_date").alias("deleted_load_date"),
                F.col("_ingested_at").alias("deleted_ingested_at"),
                "_source_name")
        .createOrReplaceTempView("ppd_deletes_batch"))
    spark_s.sql(f"""
        MERGE INTO {TOMBSTONES} t USING ppd_deletes_batch s
        ON t.transaction_id = s.transaction_id
        WHEN MATCHED AND s.deleted_load_date > t.deleted_load_date THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)

    # 6. Shape the silver rows.
    src = latest.select(
        F.col("txn_id").alias("transaction_id"),
        F.col("price_n").alias("price"),
        F.col("transfer_ts").alias("date_of_transfer"),
        F.to_date("transfer_ts").alias("transfer_date"),
        F.col("postcode_c").alias("postcode"),
        F.split("postcode_c", " ").getItem(0).alias("outward_code"),
        "property_type",
        (F.col("old_new") == "Y").alias("is_new_build"),
        F.when(F.col("duration") == "F", "Freehold").when(F.col("duration") == "L", "Leasehold").alias("tenure"),
        "paon", "saon", "street", "locality", "town_city", "district", "county", "ppd_category",
        "dq_warnings", "_source_name", "_load_date",
        F.current_timestamp().alias("_updated_at"),
        "record_status", "_ingested_at",
    )

    # 7. Block inserts and updates that a newer-or-equal delete supersedes.
    #    (Prevents a late or replayed file from resurrecting a deleted sale.)
    tomb = spark_s.table(TOMBSTONES).select("transaction_id", "deleted_load_date")
    upserts = (src.filter("record_status <> 'D'").alias("s")
               .join(tomb.alias("d"),
                     (F.col("s.transaction_id") == F.col("d.transaction_id"))
                     & (F.col("d.deleted_load_date") >= F.col("s._load_date")),
                     "left_anti"))
    final = upserts.unionByName(src.filter("record_status = 'D'"))
    final.createOrReplaceTempView("ppd_batch")

    # 8. Merge. Older loads never overwrite newer rows.
    set_all = ", ".join(f"t.{c} = s.{c}" for c in DATA_COLS)
    ins_cols = ", ".join(DATA_COLS + ["is_deleted", "deleted_at"])
    ins_vals = ", ".join([f"s.{c}" for c in DATA_COLS] + ["false", "NULL"])
    spark_s.sql(f"""
        MERGE INTO {SILVER} t USING ppd_batch s
        ON t.transaction_id = s.transaction_id
        WHEN MATCHED AND s.record_status = 'D' AND s._load_date >= t._load_date THEN UPDATE SET
            t.is_deleted = true, t.deleted_at = s._ingested_at,
            t._load_date = s._load_date, t._updated_at = s._updated_at
        WHEN MATCHED AND s.record_status <> 'D' AND s._load_date >= t._load_date THEN UPDATE SET
            {set_all}, t.is_deleted = false, t.deleted_at = NULL
        WHEN NOT MATCHED AND s.record_status <> 'D' THEN INSERT ({ins_cols}) VALUES ({ins_vals})
    """)


(spark.readStream.table(BRONZE)
    .writeStream
    .foreachBatch(process_batch)
    .option("checkpointLocation", CHECKPOINT)
    .trigger(availableNow=True)
    .start()
    .awaitTermination())

# COMMAND ----------

display(spark.sql(f"SELECT COUNT(*) AS rows, COUNT(DISTINCT transaction_id) AS distinct_ids FROM {SILVER}"))
display(spark.sql(f"SELECT COUNT(*) AS quarantined_rows FROM {QUARANTINE}"))
display(spark.sql(f"SELECT COUNT(*) AS tombstones FROM {TOMBSTONES}"))
display(spark.sql(f"SELECT COUNT(*) AS rows_with_warnings FROM {SILVER} WHERE size(dq_warnings) > 0"))
display(spark.sql(f"""
    SELECT COUNT(*) AS tombstoned_ids_present_in_silver
    FROM {SILVER} s JOIN {TOMBSTONES} d USING (transaction_id)
    WHERE NOT s.is_deleted
"""))

# COMMAND ----------

spark.sql(f"CREATE OR REPLACE TABLE {SILVER}_test DEEP CLONE {SILVER}")
spark.sql(f"CREATE OR REPLACE TABLE {TOMBSTONES}_test DEEP CLONE {TOMBSTONES}")

tomb_id = spark.table(TOMBSTONES).limit(1).collect()[0]["transaction_id"]
live_id = spark.table(SILVER).filter("NOT is_deleted").limit(1).collect()[0]["transaction_id"]

def fake_row(txn, status, load_date):
    return (spark.table(BRONZE).limit(1)
        .withColumn("transaction_id", F.lit(txn))
        .withColumn("record_status", F.lit(status))
        .withColumn("price", F.lit("100000"))
        .withColumn("date_of_transfer", F.lit("2020-01-01 00:00"))
        .withColumn("postcode", F.lit("AB1 2CD"))
        .withColumn("property_type", F.lit("D"))
        .withColumn("old_new", F.lit("N"))
        .withColumn("duration", F.lit("F"))
        .withColumn("_source_name", F.lit("ppd_yearly"))
        .withColumn("_load_date", F.lit(load_date))
        .withColumn("_ingested_at", F.current_timestamp()))

REAL = (SILVER, TOMBSTONES)
SILVER, TOMBSTONES = f"{SILVER}_test", f"{TOMBSTONES}_test"
try:
    # Test A: an OLDER file tries to re-insert a deleted transaction. Must be blocked.
    process_batch(fake_row(tomb_id, "A", "2026-12-01"), 1)
    # Test B: a NEWER delete arrives for a live transaction. Must soft-delete it.
    process_batch(fake_row(live_id, "D", "2026-12-10"), 2)
finally:
    SILVER, TOMBSTONES = REAL

display(spark.sql(f"SELECT COUNT(*) AS test_A_rows_resurrected FROM {SILVER}_test WHERE transaction_id = '{tomb_id}'"))
display(spark.sql(f"SELECT transaction_id, is_deleted, deleted_at FROM {SILVER}_test WHERE transaction_id = '{live_id}'"))

spark.sql(f"DROP TABLE IF EXISTS {SILVER}_test")
spark.sql(f"DROP TABLE IF EXISTS {TOMBSTONES}_test")

# COMMAND ----------

# DBTITLE 1,Silver Layer Delivery Report: UK Price Paid Data
# MAGIC %md
# MAGIC # Silver Layer Delivery Report: UK Price Paid Data
# MAGIC
# MAGIC ## Executive summary
# MAGIC
# MAGIC The silver layer for UK Price Paid Data (PPD) was rebuilt from bronze into `workspace.property.silver_ppd` and now holds **1,085,447 property transactions — one row per transaction ID, with no duplicates**. Data-quality enforcement is working as designed: no rows were quarantined, 2,742 rows (about 0.25% of silver) carry a soft warning for a missing postcode, and 1,408 delete records are tracked as tombstones. Soft-delete integrity holds end to end: no deleted transaction appears as live in silver, an older replayed file cannot resurrect a deleted sale, and a newer delete correctly soft-deletes a live transaction.
# MAGIC
# MAGIC ## How the silver layer is built
# MAGIC
# MAGIC * **Defensive parsing and rule-based triage.** Bronze rows are parsed with tolerant casts (price, transfer date) and normalized postcodes, then checked against four hard rules — a usable transaction ID, a positive price, a valid transfer date, and a known property type. A hard-rule failure sends the row to the quarantine table with its reasons recorded; a missing postcode is a soft rule that keeps the row in silver with a data-quality warning. :citation[notebook_cell.f6259a8b-7e78-42bd-9cf1-a1c7417d4716]
# MAGIC * **One record per transaction, newest wins.** The pipeline runs as a streaming batch job over bronze. Within each batch it keeps the record with the newest load date — preferring the monthly feed over the yearly snapshot on a tie, then the latest ingestion time — and merges into silver so an older load never overwrites a newer row. :citation[notebook_cell.11e4c1ee-f0bc-47f7-b995-3290d253c6a7]
# MAGIC * **Deletes are enforced with tombstones.** Every delete is recorded in a tombstone table (the latest delete seen for each transaction), and upserts superseded by a newer-or-equal delete are dropped before the merge — preventing a late or replayed file from resurrecting a deleted sale. :citation[notebook_cell.11e4c1ee-f0bc-47f7-b995-3290d253c6a7]
# MAGIC
# MAGIC ## Data quality snapshot
# MAGIC
# MAGIC The validation queries confirm the full dataset landed cleanly:
# MAGIC
# MAGIC :::{embed}
# MAGIC notebook-output/v1/cell/a3959091-0a5c-47ea-96c3-fe699542107d/result/0
# MAGIC :::
# MAGIC
# MAGIC | Check | Result |
# MAGIC | --- | --- |
# MAGIC | Quarantined rows | 0 |
# MAGIC | Tombstoned transactions | 1,408 |
# MAGIC | Rows with data-quality warnings | 2,742 (about 0.25% of rows) |
# MAGIC | Tombstoned IDs still live in silver | 0 |
# MAGIC
# MAGIC The zero row-count in the last check means every tombstoned transaction that exists in silver is flagged as deleted — no deleted sale is presented as live. :citation[notebook_cell.a3959091-0a5c-47ea-96c3-fe699542107d]
# MAGIC
# MAGIC ## Soft-delete integrity tests
# MAGIC
# MAGIC Two tests ran against cloned copies of the silver and tombstone tables to prove the delete semantics in isolation:
# MAGIC
# MAGIC * **Test A — an older file cannot resurrect a deleted sale.** A replayed file with an older load date (2026-12-01) tried to re-insert a transaction that had already been deleted. The tombstone anti-join blocked it, and zero rows were resurrected. :citation[notebook_cell.5f9a395c-3312-4f3e-86df-20c8f727fe16]
# MAGIC
# MAGIC :::{embed}
# MAGIC notebook-output/v1/cell/5f9a395c-3312-4f3e-86df-20c8f727fe16/result/0
# MAGIC :::
# MAGIC
# MAGIC * **Test B — a newer delete soft-deletes a live transaction.** A delete with a newer load date (2026-12-10) arrived for a transaction that was live in silver. The transaction was correctly soft-deleted — flagged `is_deleted` with a deletion timestamp — rather than removed. :citation[notebook_cell.5f9a395c-3312-4f3e-86df-20c8f727fe16]
# MAGIC
# MAGIC :::{embed}
# MAGIC notebook-output/v1/cell/5f9a395c-3312-4f3e-86df-20c8f727fe16/result/1
# MAGIC :::
# MAGIC
# MAGIC ## Conclusion
# MAGIC
# MAGIC The silver layer is complete and healthy: 1,085,447 unique transactions, a clean quarantine (0 rows), enforced deletes via 1,408 tombstones, and both integrity tests passing. The only residual data-quality gap is the 2,742 rows missing a postcode (about 0.25%), which are retained with warnings rather than discarded. As new monthly files arrive, the same validation checks should be rerun to confirm quarantine volume, warning share, and tombstone enforcement stay within these baselines.