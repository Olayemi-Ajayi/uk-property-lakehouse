# Databricks notebook source
# MAGIC %md
# MAGIC # 02 Silver: Price Paid Data
# MAGIC Types the columns, applies data quality rules (hard rules quarantine, soft rules warn),
# MAGIC records deletes in a tombstone table and merges changes into `silver_ppd`.
# MAGIC Incremental and safe to re-run. Use `00_reset_rebuild` for a full rebuild.
# MAGIC Set the `run_tests` widget to true to run the soft-delete and replay tests on clones.

# COMMAND ----------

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

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {SILVER} (
  transaction_id STRING, price BIGINT, date_of_transfer TIMESTAMP, transfer_date DATE,
  postcode STRING, outward_code STRING, property_type STRING, is_new_build BOOLEAN,
  tenure STRING, paon STRING, saon STRING, street STRING, locality STRING,
  town_city STRING, district STRING, county STRING, ppd_category STRING,
  dq_warnings ARRAY<STRING>, is_deleted BOOLEAN, deleted_at TIMESTAMP,
  _source_name STRING, _load_date STRING, _updated_at TIMESTAMP
)""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {QUARANTINE} (
  transaction_id STRING, price STRING, date_of_transfer STRING, postcode STRING,
  property_type STRING, old_new STRING, duration STRING, paon STRING, saon STRING,
  street STRING, locality STRING, town_city STRING, district STRING, county STRING,
  ppd_category STRING, record_status STRING, _source_file STRING, _source_name STRING,
  _load_date STRING, _ingested_at TIMESTAMP, failed_rules ARRAY<STRING>,
  _quarantined_at TIMESTAMP
)""")

# One row per deleted transaction: the latest delete we have ever seen for it.
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {TOMBSTONES} (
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

# Optional tests on clones of the real tables. Off by default so scheduled runs skip them.
dbutils.widgets.text("run_tests", "false")

if dbutils.widgets.get("run_tests").lower() == "true":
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