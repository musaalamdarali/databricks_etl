-- Unity Catalog setup: schemas, checkpoint volume, Bronze and Silver Delta tables.
-- Safe to re-run (everything is IF NOT EXISTS).
-- The catalog is set once here; Free Edition's default catalog is `workspace`.
-- Local:      python databricks/run_sql.py databricks/01_setup_unity_catalog.sql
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

-- Progress marker for the clickstream merge: last Bronze offset applied to Silver, per Kafka partition.
CREATE TABLE IF NOT EXISTS silver._clickstream_checkpoint (partition INT, last_offset BIGINT);

-- =====================================================================
-- Silver: current state of the 20 Postgres tables, rebuilt from CDC.
-- Every table carries: _lsn (Postgres log position of the row version),
-- _op (c/u/r), _source_ts (commit time) and _merged_at.
-- =====================================================================
CREATE TABLE IF NOT EXISTS silver.sellers (
  seller_id BIGINT, business_name STRING, gstin STRING, seller_tier STRING, commission_rate DECIMAL(5,2),
  warehouse_city STRING, warehouse_state STRING, rating DECIMAL(3,2), account_status STRING,
  onboarded_at TIMESTAMP, updated_at TIMESTAMP,
  _lsn BIGINT, _op STRING, _source_ts TIMESTAMP, _merged_at TIMESTAMP
) CLUSTER BY (seller_id);

CREATE TABLE IF NOT EXISTS silver.categories (
  category_id BIGINT, category_name STRING, parent_category_id BIGINT,
  _lsn BIGINT, _op STRING, _source_ts TIMESTAMP, _merged_at TIMESTAMP
);

CREATE TABLE IF NOT EXISTS silver.products (
  product_id BIGINT, category_id BIGINT, product_name STRING, brand STRING, base_mrp DECIMAL(18,2),
  created_at TIMESTAMP,
  _lsn BIGINT, _op STRING, _source_ts TIMESTAMP, _merged_at TIMESTAMP
);

CREATE TABLE IF NOT EXISTS silver.product_variants (
  variant_id BIGINT, product_id BIGINT, sku_code STRING, color STRING, size STRING, weight_grams INT,
  _lsn BIGINT, _op STRING, _source_ts TIMESTAMP, _merged_at TIMESTAMP
);

CREATE TABLE IF NOT EXISTS silver.seller_offers (
  offer_id BIGINT, seller_id BIGINT, variant_id BIGINT, offer_price DECIMAL(18,2), cost_price DECIMAL(18,2),
  is_buy_box_winner BOOLEAN, is_active BOOLEAN, updated_at TIMESTAMP,
  _lsn BIGINT, _op STRING, _source_ts TIMESTAMP, _merged_at TIMESTAMP
) CLUSTER BY (seller_id);

CREATE TABLE IF NOT EXISTS silver.inventory (
  inventory_id BIGINT, offer_id BIGINT, seller_id BIGINT, variant_id BIGINT, stock_on_hand INT,
  reserved_stock INT, updated_at TIMESTAMP,
  _lsn BIGINT, _op STRING, _source_ts TIMESTAMP, _merged_at TIMESTAMP
) CLUSTER BY (seller_id);

CREATE TABLE IF NOT EXISTS silver.customers (
  customer_id BIGINT, full_name STRING, email STRING, phone STRING, loyalty_segment STRING,
  acquisition_channel STRING, created_at TIMESTAMP,
  _lsn BIGINT, _op STRING, _source_ts TIMESTAMP, _merged_at TIMESTAMP
) CLUSTER BY (customer_id);

CREATE TABLE IF NOT EXISTS silver.customer_addresses (
  address_id BIGINT, customer_id BIGINT, address_type STRING, city STRING, state STRING, city_tier STRING,
  pincode STRING,
  _lsn BIGINT, _op STRING, _source_ts TIMESTAMP, _merged_at TIMESTAMP
) CLUSTER BY (customer_id);

CREATE TABLE IF NOT EXISTS silver.promotions (
  promo_id BIGINT, promo_code STRING, discount_type STRING, discount_value DECIMAL(18,2),
  min_order_value DECIMAL(18,2), is_active BOOLEAN,
  _lsn BIGINT, _op STRING, _source_ts TIMESTAMP, _merged_at TIMESTAMP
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
  _lsn BIGINT, _op STRING, _source_ts TIMESTAMP, _merged_at TIMESTAMP
);

-- Progress marker for the CDC merge: last Bronze offset applied to Silver, per Kafka partition.
CREATE TABLE IF NOT EXISTS silver._cdc_checkpoint (partition INT, last_offset BIGINT);
