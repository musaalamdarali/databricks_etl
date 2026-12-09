-- Unity Catalog setup: schemas, checkpoint volume, Bronze and Silver Delta tables.
-- Safe to re-run (everything is IF NOT EXISTS).
-- The catalog is set once here; Free Edition's default catalog is `workspace`.
-- Local:      python databricks/run_sql.py databricks/sql/setup_unity_catalog.sql
-- Workspace:  open in the SQL editor and run all.

USE CATALOG workspace;

CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;

CREATE VOLUME IF NOT EXISTS bronze.checkpoints;

-- =====================================================================
-- Bronze: raw Kafka payloads + Kafka metadata
-- =====================================================================
CREATE TABLE IF NOT EXISTS bronze.clickstream_raw (
  key STRING, value STRING, topic STRING, partition INT, offset BIGINT,
  kafka_timestamp TIMESTAMP, _ingested_at TIMESTAMP
);

CREATE TABLE IF NOT EXISTS bronze.seller_events_raw (
  key STRING, value STRING, topic STRING, partition INT, offset BIGINT,
  kafka_timestamp TIMESTAMP, _ingested_at TIMESTAMP
);

CREATE TABLE IF NOT EXISTS bronze.cdc_postgres_raw (
  key STRING, value STRING, topic STRING, partition INT, offset BIGINT,
  kafka_timestamp TIMESTAMP, _ingested_at TIMESTAMP
) CLUSTER BY (partition, offset);

-- =====================================================================
-- Silver: clickstream (deduplicated)
-- =====================================================================
CREATE TABLE IF NOT EXISTS silver.clickstream_events (
  event_id STRING, event_type STRING, session_id STRING, customer_id BIGINT, utm_source STRING,
  device STRING, city STRING, event_ts TIMESTAMP, search_query STRING, offer_id BIGINT, variant_id BIGINT,
  seller_id BIGINT, price DOUBLE, quantity INT, cart_items INT,
  event_date DATE, kafka_partition INT, kafka_offset BIGINT, kafka_timestamp TIMESTAMP,
  _loaded_at TIMESTAMP
) CLUSTER BY (event_date, session_id);

-- Progress marker for Silver: the last Bronze table version applied, per source ('clickstream', 'cdc').
CREATE TABLE IF NOT EXISTS silver._cdf_progress (source STRING, last_version BIGINT);

-- =====================================================================
-- Silver: current state of the 20 Postgres tables, rebuilt from CDC.
-- Every table carries: _lsn (Postgres log position of the row version),
-- _op (c/u/r), _source_ts (commit time) and _merged_at.
-- =====================================================================
CREATE TABLE IF NOT EXISTS silver.sellers (
  seller_id BIGINT, business_name STRING, gstin STRING, seller_tier STRING, commission_rate DECIMAL(5,2),
  warehouse_city STRING, warehouse_state STRING, rating DECIMAL(3,2), account_status STRING,
  onboarded_at TIMESTAMP, updated_at TIMESTAMP,
  _lsn BIGINT, _op STRING, _source_ts TIMESTAMP, _merged_at TIMESTAMP,
  _is_deleted BOOLEAN, _deleted_at TIMESTAMP
) CLUSTER BY (seller_id);

CREATE TABLE IF NOT EXISTS silver.categories (
  category_id BIGINT, category_name STRING, parent_category_id BIGINT,
  _lsn BIGINT, _op STRING, _source_ts TIMESTAMP, _merged_at TIMESTAMP,
  _is_deleted BOOLEAN, _deleted_at TIMESTAMP
);

CREATE TABLE IF NOT EXISTS silver.products (
  product_id BIGINT, category_id BIGINT, product_name STRING, brand STRING, base_mrp DECIMAL(18,2),
  created_at TIMESTAMP,
  _lsn BIGINT, _op STRING, _source_ts TIMESTAMP, _merged_at TIMESTAMP,
  _is_deleted BOOLEAN, _deleted_at TIMESTAMP
);

CREATE TABLE IF NOT EXISTS silver.product_variants (
  variant_id BIGINT, product_id BIGINT, sku_code STRING, color STRING, size STRING, weight_grams INT,
  _lsn BIGINT, _op STRING, _source_ts TIMESTAMP, _merged_at TIMESTAMP,
  _is_deleted BOOLEAN, _deleted_at TIMESTAMP
);

CREATE TABLE IF NOT EXISTS silver.seller_offers (
  offer_id BIGINT, seller_id BIGINT, variant_id BIGINT, offer_price DECIMAL(18,2), cost_price DECIMAL(18,2),
  is_buy_box_winner BOOLEAN, is_active BOOLEAN, updated_at TIMESTAMP,
  _lsn BIGINT, _op STRING, _source_ts TIMESTAMP, _merged_at TIMESTAMP,
  _is_deleted BOOLEAN, _deleted_at TIMESTAMP
) CLUSTER BY (seller_id);

CREATE TABLE IF NOT EXISTS silver.inventory (
  inventory_id BIGINT, offer_id BIGINT, seller_id BIGINT, variant_id BIGINT, stock_on_hand INT,
  reserved_stock INT, updated_at TIMESTAMP,
  _lsn BIGINT, _op STRING, _source_ts TIMESTAMP, _merged_at TIMESTAMP,
  _is_deleted BOOLEAN, _deleted_at TIMESTAMP
) CLUSTER BY (seller_id);

CREATE TABLE IF NOT EXISTS silver.customers (
  customer_id BIGINT, full_name STRING, email STRING, phone STRING, loyalty_segment STRING,
  acquisition_channel STRING, created_at TIMESTAMP,
  _lsn BIGINT, _op STRING, _source_ts TIMESTAMP, _merged_at TIMESTAMP,
  _is_deleted BOOLEAN, _deleted_at TIMESTAMP
) CLUSTER BY (customer_id);

CREATE TABLE IF NOT EXISTS silver.customer_addresses (
  address_id BIGINT, customer_id BIGINT, address_type STRING, city STRING, state STRING, city_tier STRING,
  pincode STRING,
  _lsn BIGINT, _op STRING, _source_ts TIMESTAMP, _merged_at TIMESTAMP,
  _is_deleted BOOLEAN, _deleted_at TIMESTAMP
) CLUSTER BY (customer_id);

CREATE TABLE IF NOT EXISTS silver.promotions (
  promo_id BIGINT, promo_code STRING, discount_type STRING, discount_value DECIMAL(18,2),
  min_order_value DECIMAL(18,2), is_active BOOLEAN,
  _lsn BIGINT, _op STRING, _source_ts TIMESTAMP, _merged_at TIMESTAMP,
  _is_deleted BOOLEAN, _deleted_at TIMESTAMP
);

CREATE TABLE IF NOT EXISTS silver.carts (
  cart_id BIGINT, customer_id BIGINT, cart_status STRING, updated_at TIMESTAMP,
  _lsn BIGINT, _op STRING, _source_ts TIMESTAMP, _merged_at TIMESTAMP
) CLUSTER BY (customer_id);

CREATE TABLE IF NOT EXISTS silver.cart_items (
  cart_item_id BIGINT, cart_id BIGINT, offer_id BIGINT, quantity INT, added_at TIMESTAMP,
  _lsn BIGINT, _op STRING, _source_ts TIMESTAMP, _merged_at TIMESTAMP
) CLUSTER BY (cart_id);

-- order_date is derived from created_at during the merge (it is not a source column).
CREATE TABLE IF NOT EXISTS silver.orders (
  order_id BIGINT, customer_id BIGINT, address_id BIGINT, promo_id BIGINT, session_id STRING,
  utm_source STRING, order_status STRING, gross_amount DECIMAL(18,2), discount_amount DECIMAL(18,2),
  net_amount DECIMAL(18,2), shipping_city STRING, shipping_state STRING, created_at TIMESTAMP,
  updated_at TIMESTAMP, closed_at TIMESTAMP, order_date DATE,
  _lsn BIGINT, _op STRING, _source_ts TIMESTAMP, _merged_at TIMESTAMP
) CLUSTER BY (order_date, customer_id);

CREATE TABLE IF NOT EXISTS silver.order_items (
  order_item_id BIGINT, order_id BIGINT, offer_id BIGINT, seller_id BIGINT, variant_id BIGINT, quantity INT,
  unit_price DECIMAL(18,2), commission_fee DECIMAL(18,2), item_status STRING, updated_at TIMESTAMP,
  _lsn BIGINT, _op STRING, _source_ts TIMESTAMP, _merged_at TIMESTAMP
) CLUSTER BY (seller_id, order_id);

CREATE TABLE IF NOT EXISTS silver.payments (
  payment_id BIGINT, order_id BIGINT, payment_method STRING, payment_status STRING, gateway_name STRING,
  paid_at TIMESTAMP,
  _lsn BIGINT, _op STRING, _source_ts TIMESTAMP, _merged_at TIMESTAMP
) CLUSTER BY (order_id);

CREATE TABLE IF NOT EXISTS silver.seller_payouts (
  payout_id BIGINT, seller_id BIGINT, order_item_id BIGINT, net_payout_amount DECIMAL(18,2),
  payout_status STRING, settled_at TIMESTAMP,
  _lsn BIGINT, _op STRING, _source_ts TIMESTAMP, _merged_at TIMESTAMP
) CLUSTER BY (seller_id);

CREATE TABLE IF NOT EXISTS silver.shipments (
  shipment_id BIGINT, order_item_id BIGINT, seller_id BIGINT, courier_partner STRING, awb_number STRING,
  sla_breached BOOLEAN, shipped_at TIMESTAMP, delivered_at TIMESTAMP,
  _lsn BIGINT, _op STRING, _source_ts TIMESTAMP, _merged_at TIMESTAMP
) CLUSTER BY (seller_id);

CREATE TABLE IF NOT EXISTS silver.returns_refunds (
  return_id BIGINT, order_item_id BIGINT, return_reason STRING, refund_amount DECIMAL(18,2),
  refund_status STRING, requested_at TIMESTAMP,
  _lsn BIGINT, _op STRING, _source_ts TIMESTAMP, _merged_at TIMESTAMP
) CLUSTER BY (order_item_id);

CREATE TABLE IF NOT EXISTS silver.product_reviews (
  review_id BIGINT, order_item_id BIGINT, customer_id BIGINT, variant_id BIGINT, seller_id BIGINT,
  rating INT, review_text STRING, created_at TIMESTAMP,
  _lsn BIGINT, _op STRING, _source_ts TIMESTAMP, _merged_at TIMESTAMP
) CLUSTER BY (seller_id);

CREATE TABLE IF NOT EXISTS silver.support_tickets (
  ticket_id BIGINT, order_item_id BIGINT, customer_id BIGINT, seller_id BIGINT, issue_category STRING,
  ticket_status STRING, resolution_time_mins INT, created_at TIMESTAMP,
  _lsn BIGINT, _op STRING, _source_ts TIMESTAMP, _merged_at TIMESTAMP
) CLUSTER BY (seller_id);

CREATE TABLE IF NOT EXISTS silver.marketing_spend (
  spend_id BIGINT, spend_date DATE, utm_source STRING, spend_amount DECIMAL(18,2),
  _lsn BIGINT, _op STRING, _source_ts TIMESTAMP, _merged_at TIMESTAMP,
  _is_deleted BOOLEAN, _deleted_at TIMESTAMP
);

-- =====================================================================
-- Change Data Feed: Delta records every row-level change by table version.
-- Silver reads the changes of Bronze, and Gold reads the changes of Silver, so each run
-- processes only what changed since the version it last read. Safe to re-run.
-- =====================================================================
ALTER TABLE bronze.clickstream_raw SET TBLPROPERTIES (delta.enableChangeDataFeed = true);
ALTER TABLE bronze.seller_events_raw SET TBLPROPERTIES (delta.enableChangeDataFeed = true);
ALTER TABLE bronze.cdc_postgres_raw SET TBLPROPERTIES (delta.enableChangeDataFeed = true);
ALTER TABLE silver.clickstream_events SET TBLPROPERTIES (delta.enableChangeDataFeed = true);
ALTER TABLE silver.sellers SET TBLPROPERTIES (delta.enableChangeDataFeed = true);
ALTER TABLE silver.categories SET TBLPROPERTIES (delta.enableChangeDataFeed = true);
ALTER TABLE silver.products SET TBLPROPERTIES (delta.enableChangeDataFeed = true);
ALTER TABLE silver.product_variants SET TBLPROPERTIES (delta.enableChangeDataFeed = true);
ALTER TABLE silver.seller_offers SET TBLPROPERTIES (delta.enableChangeDataFeed = true);
ALTER TABLE silver.inventory SET TBLPROPERTIES (delta.enableChangeDataFeed = true);
ALTER TABLE silver.customers SET TBLPROPERTIES (delta.enableChangeDataFeed = true);
ALTER TABLE silver.customer_addresses SET TBLPROPERTIES (delta.enableChangeDataFeed = true);
ALTER TABLE silver.promotions SET TBLPROPERTIES (delta.enableChangeDataFeed = true);
ALTER TABLE silver.carts SET TBLPROPERTIES (delta.enableChangeDataFeed = true);
ALTER TABLE silver.cart_items SET TBLPROPERTIES (delta.enableChangeDataFeed = true);
ALTER TABLE silver.orders SET TBLPROPERTIES (delta.enableChangeDataFeed = true);
ALTER TABLE silver.order_items SET TBLPROPERTIES (delta.enableChangeDataFeed = true);
ALTER TABLE silver.payments SET TBLPROPERTIES (delta.enableChangeDataFeed = true);
ALTER TABLE silver.seller_payouts SET TBLPROPERTIES (delta.enableChangeDataFeed = true);
ALTER TABLE silver.shipments SET TBLPROPERTIES (delta.enableChangeDataFeed = true);
ALTER TABLE silver.returns_refunds SET TBLPROPERTIES (delta.enableChangeDataFeed = true);
ALTER TABLE silver.product_reviews SET TBLPROPERTIES (delta.enableChangeDataFeed = true);
ALTER TABLE silver.support_tickets SET TBLPROPERTIES (delta.enableChangeDataFeed = true);
ALTER TABLE silver.marketing_spend SET TBLPROPERTIES (delta.enableChangeDataFeed = true);

-- =====================================================================
-- Data quality: rules live in a table, not in the code (seeded by sql/dq_rules.sql)
-- =====================================================================
CREATE SCHEMA IF NOT EXISTS dq;

-- One row per rule. rule_sql is a condition a GOOD row satisfies, written against the Silver columns.
-- action: 'quarantine' = keep the row out of Silver; 'warn' = load it and count it.
CREATE TABLE IF NOT EXISTS dq.validation_rules (
  rule_id STRING, target_table STRING, rule_name STRING, rule_sql STRING, action STRING, is_active BOOLEAN
);

-- Rows that failed a 'quarantine' rule: where they came from, which rules failed, and the raw message.
CREATE TABLE IF NOT EXISTS dq.quarantine (
  target_table STRING, kafka_partition INT, kafka_offset BIGINT, kafka_timestamp TIMESTAMP,
  record_key STRING, failed_rules ARRAY<STRING>, payload STRING, quarantined_at TIMESTAMP, run_id STRING
);

-- One row per rule per Silver run. status: passed / warned / quarantined / error (rule could not be evaluated).
CREATE TABLE IF NOT EXISTS dq.results (
  run_id STRING, target_table STRING, rule_id STRING, rule_name STRING, action STRING, status STRING,
  rows_checked BIGINT, rows_failed BIGINT, error STRING, run_ts TIMESTAMP
);

-- =====================================================================
-- Operations: run log and schema changes
-- =====================================================================
CREATE SCHEMA IF NOT EXISTS ops;

-- One row per layer per run, written by pipeline_run() in common.py.
-- status: running / success / failed. A row left 'running' means the script was killed.
CREATE TABLE IF NOT EXISTS ops.pipeline_runs (
  run_id STRING, layer STRING, started_at TIMESTAMP, ended_at TIMESTAMP, status STRING,
  rows_read BIGINT, rows_written BIGINT, error STRING
);

-- Columns Silver added by itself because they appeared in a source table (schema evolution).
CREATE TABLE IF NOT EXISTS ops.schema_changes (
  table_name STRING, column_name STRING, data_type STRING, detected_at TIMESTAMP, run_id STRING
);
