# Databricks notebook source
# MAGIC %md
# MAGIC # 00 Reset and rebuild (manual use only)
# MAGIC Drops bronze, silver and quarantine tables and every stream checkpoint, so the pipeline
# MAGIC rebuilds from the files already landed in the Volume. Landing files are never touched.
# MAGIC Set the `confirm` widget to RESET, run this notebook, then run the `uk-property-refresh` job.

# COMMAND ----------

dbutils.widgets.text("confirm", "")
if dbutils.widgets.get("confirm") != "RESET":
    dbutils.notebook.exit("Not run: set the confirm widget to RESET to drop and rebuild everything.")

# COMMAND ----------

CATALOG, SCHEMA = "workspace", "property"
LANDING = f"/Volumes/{CATALOG}/{SCHEMA}/landing"

for table in ("bronze_ppd", "bronze_hpi", "silver_ppd", "quarantine_ppd", "silver_ppd_deletes"):
    spark.sql(f"DROP TABLE IF EXISTS {CATALOG}.{SCHEMA}.{table}")

for path in ("_checkpoints", "_schemas"):
    dbutils.fs.rm(f"{LANDING}/{path}", True)

print("reset complete: now run the uk-property-refresh job")