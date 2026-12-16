# Databricks notebook source
import yaml
from pyspark.sql import functions as F

CATALOG, SCHEMA = "workspace", "property"
LANDING = f"/Volumes/{CATALOG}/{SCHEMA}/landing"

with open(f"{LANDING}/_config/sources.yml", encoding="utf-8-sig") as fh:
    CFG = yaml.safe_load(fh)

SOURCES = {s["name"]: s for s in CFG["sources"]}
ENABLED = [s for s in CFG["sources"] if s.get("enabled", True)]
print("Enabled sources:", [s["name"] for s in ENABLED])

# COMMAND ----------

spark.sql(f"DROP TABLE IF EXISTS {CATALOG}.{SCHEMA}.bronze_ppd")
dbutils.fs.rm(f"{LANDING}/_checkpoints/bronze_ppd", True)   # old notebook's checkpoint
dbutils.fs.rm(f"{LANDING}/_checkpoints/bronze", True)       # new layout
dbutils.fs.rm(f"{LANDING}/_checkpoints/silver_ppd", True)   # silver reads bronze, so reset it too

# COMMAND ----------

def ingest_source(src: dict) -> None:
    name = src["name"]
    reader = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", src["format"])
        .option("header", str(src.get("header", True)).lower())
        .option("pathGlobFilter", src["file_glob"])
    )
    if src.get("infer_schema_from_header"):
        # Column names come from the file header. Everything stays text, and any column
        # that was not in the first file lands in _rescued_data instead of being lost.
        reader = (
            reader
            .option("cloudFiles.schemaLocation", f"{LANDING}/_schemas/{name}")
            .option("cloudFiles.inferColumnTypes", "false")
            .option("cloudFiles.schemaEvolutionMode", "rescue")
        )
    else:
        cols = src.get("columns") or SOURCES[src["columns_from"]]["columns"]
        reader = reader.schema(", ".join(f"{c['name']} STRING" for c in cols))

    raw = reader.load(f"{LANDING}/{name}/*/")
    bronze = (
        raw
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_source_name", F.lit(name))
        .withColumn("_load_date", F.regexp_extract("_source_file", r"load_date=([0-9-]+)", 1))
        .withColumn("_ingested_at", F.current_timestamp())
    )
    (bronze.writeStream
        .option("checkpointLocation", f"{LANDING}/_checkpoints/bronze/{name}")
        .trigger(availableNow=True)
        .toTable(src["bronze_table"])
        .awaitTermination())
    print(f"ingested {name} -> {src['bronze_table']}")


for src in ENABLED:
    ingest_source(src)

# COMMAND ----------

display(spark.sql(f"""
    SELECT _source_name, record_status, COUNT(*) AS rows
    FROM {CATALOG}.{SCHEMA}.bronze_ppd
    GROUP BY ALL ORDER BY 1, 2
"""))

# COMMAND ----------

display(spark.sql(f"""
    SELECT _source_name, _load_date, COUNT(*) AS rows
    FROM {CATALOG}.{SCHEMA}.bronze_hpi GROUP BY ALL
"""))
display(spark.table(f"{CATALOG}.{SCHEMA}.bronze_hpi").limit(5))
display(spark.sql(f"""
    SELECT _source_name, record_status, COUNT(*) AS rows
    FROM {CATALOG}.{SCHEMA}.bronze_ppd GROUP BY ALL ORDER BY 1, 2
"""))