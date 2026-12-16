# Databricks notebook source
spark.sql("""
CREATE OR REPLACE TABLE workspace.property.gold_price_vs_hpi AS
WITH sales AS (
  SELECT upper(trim(district))        AS district_key,
         trunc(transfer_date, 'MM')   AS month_start,
         count(*)                     AS sales,
         percentile_approx(price, 0.5) AS median_price,
         avg(price)                   AS avg_price
  FROM workspace.property.silver_ppd
  WHERE NOT is_deleted AND transfer_date IS NOT NULL
  GROUP BY 1, 2
),
hpi AS (
  SELECT upper(trim(region_name)) AS district_key,
         month_start,
         area_code,
         averageprice             AS hpi_average_price,
         `index`                  AS hpi_index,
         c_12m_pct_change         AS hpi_12m_pct_change
  FROM workspace.property.silver_hpi
  WHERE substr(area_code, 1, 3) IN ('E06','E07','E08','E09','W06')
)
SELECT s.district_key, s.month_start, h.area_code,
       s.sales, s.median_price, s.avg_price,
       h.hpi_average_price, h.hpi_index, h.hpi_12m_pct_change,
       round(s.avg_price / h.hpi_average_price, 3) AS paid_vs_hpi_ratio
FROM sales s
LEFT JOIN hpi h
  ON s.district_key = h.district_key AND s.month_start = h.month_start
""")
print("built workspace.property.gold_price_vs_hpi")

# COMMAND ----------

display(spark.sql("""
WITH d AS (
  SELECT district_key, sum(sales) AS sales, max(area_code) IS NOT NULL AS matched
  FROM workspace.property.gold_price_vs_hpi
  GROUP BY district_key
)
SELECT matched, count(*) AS districts, sum(sales) AS sales,
       round(100 * sum(sales) / sum(sum(sales)) OVER (), 1) AS pct_of_sales
FROM d GROUP BY matched
"""))

display(spark.sql("""
SELECT district_key, sum(sales) AS sales
FROM workspace.property.gold_price_vs_hpi
GROUP BY district_key
HAVING max(area_code) IS NULL
ORDER BY sales DESC LIMIT 25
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