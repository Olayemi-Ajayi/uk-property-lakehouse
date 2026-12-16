# Databricks notebook source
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
       round(k.avg_price / h.hpi_average_price, 3) AS paid_vs_hpi_ratio
FROM keyed k
LEFT JOIN hpi h ON k.join_key = h.join_key AND k.month_start = h.month_start
""")
print("rebuilt workspace.property.gold_price_vs_hpi")

# COMMAND ----------

display(spark.sql("""
WITH d AS (
  SELECT district_name, sum(sales) AS sales, max(area_code) IS NOT NULL AS matched
  FROM workspace.property.gold_price_vs_hpi GROUP BY district_name
)
SELECT matched, count(*) AS districts, sum(sales) AS sales,
       round(100 * sum(sales) / sum(sum(sales)) OVER (), 2) AS pct_of_sales
FROM d GROUP BY matched
"""))

display(spark.sql("""
SELECT district_name, sum(sales) AS sales
FROM workspace.property.gold_price_vs_hpi
GROUP BY district_name HAVING max(area_code) IS NULL
ORDER BY sales DESC
"""))

# COMMAND ----------

display(spark.sql("""
SELECT district_key, month_start, sales,
       round(avg_price) AS avg_paid, round(hpi_average_price) AS hpi_average,
       paid_vs_hpi_ratio
FROM workspace.property.gold_price_vs_hpi
WHERE hpi_average_price IS NOT NULL AND sales >= 50
ORDER BY month_start DESC, sales DESC
LIMIT 20
"""))

# COMMAND ----------

display(spark.sql("""
    SELECT DISTINCT area_code, region_name
    FROM workspace.property.silver_hpi
    WHERE lower(region_name) RLIKE 'bournemouth|poole|rhondda|telford|wrekin|glamorgan|scilly|richmond'
    ORDER BY region_name
"""))

# COMMAND ----------

display(spark.sql("""
SELECT round(percentile_approx(paid_vs_hpi_ratio, 0.05), 2) AS p05,
       round(percentile_approx(paid_vs_hpi_ratio, 0.50), 2) AS median,
       round(percentile_approx(paid_vs_hpi_ratio, 0.95), 2) AS p95,
       count(*) AS district_months
FROM workspace.property.gold_price_vs_hpi
WHERE hpi_average_price IS NOT NULL AND sales >= 20
"""))