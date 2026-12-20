# Databricks notebook source
# MAGIC %md
# MAGIC # 04 Gold: price paid vs HPI
# MAGIC Rebuilds the gold tables from silver and checks that they reconcile. Safe to re-run.
# MAGIC Exploration queries live outside the job. The same models exist in dbt (`dbt_project/`).

# COMMAND ----------

def norm(col: str) -> str:
    """Upper-case, strip punctuation, drop a leading 'THE '."""
    return f"trim(regexp_replace(regexp_replace(upper(trim({col})), '[^A-Z0-9 ]', ''), '^THE ', ''))"


# Genuine renames between Price Paid district names and HPI area names (both sides normalised).
spark.sql("""
CREATE OR REPLACE TABLE workspace.property.ref_district_alias AS
SELECT * FROM VALUES
  ('RHONDDA CYNON TAFF', 'RHONDDA CYNON TAF'),
  ('WREKIN',             'TELFORD AND WREKIN')
AS t(ppd_key, hpi_key)
""")

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE workspace.property.gold_price_vs_hpi AS
WITH sales AS (
  SELECT upper(trim(district))         AS district_name,
         trunc(transfer_date, 'MM')    AS month_start,
         count(*)                      AS sales,
         percentile_approx(price, 0.5) AS median_price,
         avg(price)                    AS avg_price
  FROM workspace.property.silver_ppd
  WHERE NOT is_deleted AND transfer_date IS NOT NULL
  GROUP BY 1, 2
),
keyed AS (
  SELECT s.*, coalesce(a.hpi_key, {norm('s.district_name')}) AS join_key
  FROM sales s
  LEFT JOIN workspace.property.ref_district_alias a
    ON {norm('s.district_name')} = a.ppd_key
),
hpi AS (
  SELECT {norm('region_name')} AS join_key,
         month_start, area_code,
         averageprice     AS hpi_average_price,
         `index`          AS hpi_index,
         c_12m_pct_change AS hpi_12m_pct_change
  FROM workspace.property.silver_hpi
  WHERE substr(area_code, 1, 3) IN ('E06','E07','E08','E09','W06')
)
SELECT k.district_name, k.month_start, h.area_code,
       k.sales, k.median_price, k.avg_price,
       h.hpi_average_price, h.hpi_index, h.hpi_12m_pct_change,
       round(try_divide(k.avg_price, h.hpi_average_price), 3) AS paid_vs_hpi_ratio
FROM keyed k
LEFT JOIN hpi h ON k.join_key = h.join_key AND k.month_start = h.month_start
""")

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE TABLE workspace.property.gold_price_vs_hpi_by_type AS
WITH s AS (
  SELECT upper(trim(district))         AS district_name,
         trunc(transfer_date, 'MM')    AS month_start,
         property_type,
         coalesce(is_new_build, false) AS is_new_build,
         count(*)                      AS sales,
         avg(price)                    AS avg_price,
         percentile_approx(price, 0.5) AS median_price
  FROM workspace.property.silver_ppd
  WHERE NOT is_deleted AND transfer_date IS NOT NULL
    AND ppd_category = 'A' AND property_type IN ('D','S','T','F')
  GROUP BY 1, 2, 3, 4
)
SELECT *, round(try_divide(avg_price, hpi_type_price), 3) AS paid_vs_hpi_ratio
FROM (
  SELECT k.district_name, k.month_start, k.area_code, s.property_type, s.is_new_build,
         s.sales, s.avg_price, s.median_price,
         CASE s.property_type
           WHEN 'D' THEN h.detachedprice
           WHEN 'S' THEN h.semidetachedprice
           WHEN 'T' THEN h.terracedprice
           WHEN 'F' THEN h.flatprice
         END AS hpi_type_price
  FROM s
  JOIN (SELECT district_name, month_start, area_code
        FROM workspace.property.gold_price_vs_hpi
        WHERE area_code IS NOT NULL) k
    ON s.district_name = k.district_name AND s.month_start = k.month_start
  JOIN workspace.property.silver_hpi h
    ON h.area_code = k.area_code AND h.month_start = k.month_start
)
""")

# COMMAND ----------

# Reconciliation: gold must account for every non-deleted silver sale, or the task fails.
gold_sales = spark.sql("SELECT sum(sales) FROM workspace.property.gold_price_vs_hpi").collect()[0][0]
silver_rows = spark.sql("""
    SELECT count(*) FROM workspace.property.silver_ppd
    WHERE NOT is_deleted AND transfer_date IS NOT NULL
""").collect()[0][0]
print(f"gold sales = {gold_sales}, silver rows = {silver_rows}")
assert gold_sales == silver_rows, "gold does not reconcile to silver"

display(spark.sql("""
WITH d AS (
  SELECT district_name, sum(sales) AS sales, max(area_code) IS NOT NULL AS matched
  FROM workspace.property.gold_price_vs_hpi GROUP BY district_name
)
SELECT matched, count(*) AS districts, sum(sales) AS sales,
       round(100 * sum(sales) / sum(sum(sales)) OVER (), 3) AS pct_of_sales
FROM d GROUP BY matched
"""))