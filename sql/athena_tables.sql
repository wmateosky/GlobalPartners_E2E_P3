-- Step 8: Athena tables over the gold layer. Run each statement separately in the Athena query editor.
CREATE DATABASE IF NOT EXISTS globalpartners;

-- Metrics 1, 2, 3, 5: one row per customer per day
CREATE EXTERNAL TABLE IF NOT EXISTS globalpartners.customer_daily (
  snapshot_date date, customer_id string, first_order_date date, last_order_date date,
  is_loyalty_member boolean, revenue_on_day decimal(18,2), orders_on_day int,
  ltv_to_date decimal(18,2), orders_to_date int, clv_tier string,
  recency_days int, orders_12m int, spend_12m decimal(18,2),
  recency_level string, frequency_level string, monetary_level string,
  avg_days_between_orders double, spend_last_90d decimal(18,2),
  spend_prior_90d decimal(18,2), spend_change_pct double,
  churn_status string, rfm_segment string
)
PARTITIONED BY (dt date)
STORED AS PARQUET
LOCATION 's3://globalpartners-pipeline-dea/gold/customer_daily/'
TBLPROPERTIES (
  'projection.enabled'='true',
  'projection.dt.type'='date',
  'projection.dt.format'='yyyy-MM-dd',
  'projection.dt.range'='2020-04-21,2024-12-31',
  'storage.location.template'='s3://globalpartners-pipeline-dea/gold/customer_daily/dt=${dt}/'
);

-- Metric 4: date x location x category x hour, with calendar columns
CREATE EXTERNAL TABLE IF NOT EXISTS globalpartners.sales_daily (
  order_date date, restaurant_id string, item_category string, order_hour int,
  revenue decimal(18,2), items_sold bigint, year int, month int, week int,
  day_of_week string, is_weekend boolean, is_holiday boolean,
  holiday_name string, week_start_date date
)
STORED AS PARQUET
LOCATION 's3://globalpartners-pipeline-dea/gold/sales_daily/';

-- Metrics 6, 7: date x location
CREATE EXTERNAL TABLE IF NOT EXISTS globalpartners.location_daily (
  order_date date, restaurant_id string, revenue decimal(18,2), orders bigint,
  discounted_orders bigint, discounted_revenue decimal(18,2), discount_amount decimal(18,2)
)
STORED AS PARQUET
LOCATION 's3://globalpartners-pipeline-dea/gold/location_daily/';

-- Checks. Expected: 20,059 customers, total CLV 1607553.59; revenue 1771507.60
SELECT clv_tier, COUNT(*) AS customers, SUM(ltv_to_date) AS total_clv
FROM globalpartners.customer_daily WHERE dt = DATE '2024-02-20'
GROUP BY clv_tier ORDER BY total_clv DESC;

SELECT SUM(revenue) AS revenue, SUM(orders) AS orders FROM globalpartners.location_daily;
