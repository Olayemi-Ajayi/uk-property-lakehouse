# Databricks notebook source
import re
from pyspark.sql import functions as F, Window

CATALOG, SCHEMA = "workspace", "property"
BRONZE_HPI = f"{CATALOG}.{SCHEMA}.bronze_hpi"
SILVER_HPI = f"{CATALOG}.{SCHEMA}.silver_hpi"

KEYS = ["Date", "RegionName", "AreaCode"]
META = ["_source_file", "_source_name", "_load_date", "_ingested_at", "_rescued_data"]


def clean(name: str) -> str:
    """'12m%Change' -> 'c_12m_pct_change', 'AveragePrice' -> 'averageprice'"""
    n = re.sub(r"[^0-9a-zA-Z]+", "_", name.replace("%", "_pct_")).strip("_").lower()
    return f"c_{n}" if n[0].isdigit() else n


bronze = spark.table(BRONZE_HPI)
value_cols = [c for c in bronze.columns if c not in KEYS + META]
clean_names = [clean(c) for c in value_cols]
assert len(set(clean_names)) == len(clean_names), "column names collide after cleaning"

# Keep the most recent snapshot for each region and month.
w = Window.partitionBy("AreaCode", "Date").orderBy(F.col("_load_date").desc(), F.col("_ingested_at").desc())
latest = bronze.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1")

silver = latest.select(
    F.expr("try_to_date(Date, 'dd/MM/yyyy')").alias("month_start"),
    F.col("RegionName").alias("region_name"),
    F.col("AreaCode").alias("area_code"),
    *[F.expr(f"try_cast(`{c}` AS DOUBLE)").alias(n) for c, n in zip(value_cols, clean_names)],
    F.col("_source_file").alias("_snapshot_file"),
    F.col("_load_date").alias("_snapshot_load_date"),
)

(silver.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(SILVER_HPI))
print("columns:", spark.table(SILVER_HPI).columns)

# COMMAND ----------

display(spark.sql(f"""
    SELECT COUNT(*) AS rows,
           COUNT(DISTINCT area_code, month_start) AS distinct_keys,
           MIN(month_start) AS first_month, MAX(month_start) AS last_month,
           SUM(CASE WHEN month_start IS NULL THEN 1 ELSE 0 END) AS bad_dates
    FROM {SILVER_HPI}
"""))
display(spark.sql(f"SELECT DISTINCT _snapshot_file FROM {SILVER_HPI}"))
display(spark.table(SILVER_HPI).limit(5))