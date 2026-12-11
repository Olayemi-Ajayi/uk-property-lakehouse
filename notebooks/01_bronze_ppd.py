# Databricks notebook source
from pyspark.sql import functions as F

CATALOG, SCHEMA = "workspace", "property"
LANDING = f"/Volumes/{CATALOG}/{SCHEMA}/landing"
CHECKPOINT = f"{LANDING}/_checkpoints/bronze_ppd"
TARGET = f"{CATALOG}.{SCHEMA}.bronze_ppd"

# Same 16 columns as config/sources.yml. Bronze keeps everything as STRING;
# casting and quality rules happen in silver, so a bad value never breaks ingestion.
COLUMNS = [
    "transaction_id", "price", "date_of_transfer", "postcode", "property_type",
    "old_new", "duration", "paon", "saon", "street", "locality", "town_city",
    "district", "county", "ppd_category", "record_status",
]
SCHEMA_DDL = ", ".join(f"{c} STRING" for c in COLUMNS)

# COMMAND ----------

raw = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("header", "false")
    .option("pathGlobFilter", "pp-*.csv")
    .schema(SCHEMA_DDL)
    .load(f"{LANDING}/ppd_*/*/")
)

bronze = (
    raw
    .withColumn("_source_file", F.col("_metadata.file_path"))
    .withColumn("_source_name", F.regexp_extract("_source_file", r"/landing/(ppd_[a-z]+)/", 1))
    .withColumn("_load_date", F.regexp_extract("_source_file", r"load_date=([0-9-]+)", 1))
    .withColumn("_ingested_at", F.current_timestamp())
)

query = (
    bronze.writeStream
    .option("checkpointLocation", CHECKPOINT)
    .trigger(availableNow=True)
    .toTable(TARGET)
)
query.awaitTermination()

# COMMAND ----------

display(spark.sql(f"""
    SELECT _source_name, _load_date, record_status, COUNT(*) AS rows
    FROM {TARGET}
    GROUP BY ALL
    ORDER BY 1, 2, 3
"""))
display(spark.table(TARGET).limit(5))