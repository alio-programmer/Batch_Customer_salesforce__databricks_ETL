# Databricks notebook source
# MAGIC %sql
# MAGIC CREATE OR REPLACE VIEW retail_q.retail_gold.dim_customer AS
# MAGIC
# MAGIC SELECT 
# MAGIC     id AS customer_id,
# MAGIC     customer_name,
# MAGIC     type AS customer_type,
# MAGIC     billing_street,
# MAGIC     billing_city,
# MAGIC     billing_state,
# MAGIC     phone,
# MAGIC     website,
# MAGIC     industry,
# MAGIC     annual_revenue,
# MAGIC     number_of_employess,
# MAGIC     description
# MAGIC
# MAGIC FROM retail_q.retail_silver.accounts
# MAGIC WHERE is_deleted = FALSE AND is_active=true;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE VIEW retail_q.retail_gold.dim_product AS
# MAGIC
# MAGIC SELECT
# MAGIC     product_id,
# MAGIC     product_name,
# MAGIC     category,
# MAGIC     subcategory,
# MAGIC     brand,
# MAGIC     product_segment,
# MAGIC     unit_price,
# MAGIC     supplier_name,
# MAGIC     launch_date,
# MAGIC     updated_at
# MAGIC
# MAGIC FROM retail_q.retail_silver.product_catalog
# MAGIC where is_active=true;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE VIEW retail_q.retail_gold.fact_inventory AS
# MAGIC
# MAGIC SELECT
# MAGIC     inventory_id,
# MAGIC     product_id,
# MAGIC     stock_quantity,
# MAGIC     reorder_level,
# MAGIC     inventory_status,
# MAGIC     warehouse_location,
# MAGIC     last_stock_update
# MAGIC FROM retail_q.retail_silver.inventory;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE retail_q.retail_gold.calendar AS
# MAGIC WITH date_range AS (
# MAGIC     SELECT explode(sequence(
# MAGIC         to_date(:start_date),
# MAGIC         to_date(:end_date),
# MAGIC         interval 1 day
# MAGIC         )) AS date
# MAGIC     )
# MAGIC     SELECT
# MAGIC         date,
# MAGIC         year(date) AS year,
# MAGIC         quarter(date) AS quarter,
# MAGIC         month(date) AS month,
# MAGIC         date_format(date, 'MMMM') AS month_name,
# MAGIC         date_format(date, 'MMM') AS month_short_name,
# MAGIC         weekofyear(date) AS week_of_year,
# MAGIC         dayofmonth(date) AS day_of_month,
# MAGIC         dayofweek(date) AS day_of_week,
# MAGIC         date_format(date, 'EEEE') AS day_of_week_name,
# MAGIC         date_format(date, 'EEE') AS day_of_week_short_name,
# MAGIC         dayofyear(date) AS day_of_year,
# MAGIC         CASE WHEN dayofweek(date) IN (1, 7) THEN TRUE ELSE FALSE END AS is_weekend,
# MAGIC         CASE WHEN dayofweek(date) NOT IN (1, 7) THEN TRUE ELSE FALSE END AS is_weekday,
# MAGIC         concat(year(date), '-Q', quarter(date)) AS year_quarter,
# MAGIC         date_format(date, 'yyyy-MM') AS year_month,
# MAGIC         last_day(date) AS last_day_of_month,
# MAGIC         date = last_day(date) AS is_last_day_of_month,
# MAGIC         date = date_trunc('month', date) AS is_first_day_of_month
# MAGIC     FROM date_range
# MAGIC     ORDER BY date