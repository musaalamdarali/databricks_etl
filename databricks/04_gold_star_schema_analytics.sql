-- Gold: star schema and business scorecards, updated incrementally from Silver.
--
-- How a run works:
--   1. Views (gold.v_*) hold the business logic for every Gold table, written once.
--   2. gold._run_window holds the time window of this run: Silver rows loaded after the last
--      successful run (low) and up to the newest row visible now (high).
--   3. gold._changed_* tables list the keys touched by Silver rows inside that window.
--   4. Each Gold table is MERGEd from its view, filtered to the changed keys only.
--   5. The window's upper bound is saved in gold._watermark. It is saved last, so a failed run
--      is simply repeated by the next one (every MERGE is safe to repeat).
--
-- The first run has no watermark, so it processes everything. To force a full refresh later:
--   TRUNCATE TABLE workspace.gold._watermark;
--
-- Assumes Silver (step 03) is not running at the same time as this file.
-- Dimensions hold current state only (Silver keeps the latest row per key; no SCD2 history).
-- Time is compressed in the simulator, so order-to-delivery durations are minutes, not days.
-- Local:      python databricks/run_sql.py databricks/04_gold_star_schema_analytics.sql
-- Workspace:  open in the SQL editor and run all.

USE CATALOG workspace;

-- =====================================================================
-- 1. Business logic, as views
-- =====================================================================
CREATE OR REPLACE VIEW gold.v_dim_sellers AS
SELECT seller_id, business_name, gstin, seller_tier, commission_rate, warehouse_city, warehouse_state,
       rating AS seller_rating, account_status, onboarded_at
FROM silver.sellers;

CREATE OR REPLACE VIEW gold.v_dim_customers AS
WITH primary_address AS (
  SELECT customer_id, city, state, city_tier, pincode,
         row_number() OVER (PARTITION BY customer_id
                            ORDER BY CASE address_type WHEN 'HOME' THEN 0 ELSE 1 END, address_id) AS rn
  FROM silver.customer_addresses
)
SELECT c.customer_id, c.full_name, c.email, c.phone, c.loyalty_segment, c.acquisition_channel, c.created_at,
       a.city, a.state, a.city_tier, a.pincode
FROM silver.customers c
LEFT JOIN primary_address a ON a.customer_id = c.customer_id AND a.rn = 1;

CREATE OR REPLACE VIEW gold.v_dim_products_variants AS
SELECT v.variant_id, v.sku_code, v.color, v.size, v.weight_grams,
       p.product_id, p.product_name, p.brand, p.base_mrp,
       c.category_id, c.category_name, pc.category_name AS parent_category_name
FROM silver.product_variants v
JOIN silver.products p ON p.product_id = v.product_id
JOIN silver.categories c ON c.category_id = p.category_id
LEFT JOIN silver.categories pc ON pc.category_id = c.parent_category_id;

-- One row per order line. The order-level discount is shared across lines in proportion to line value.
CREATE OR REPLACE VIEW gold.v_fact_order_items AS
SELECT i.order_item_id, i.order_id, o.order_date, o.created_at AS ordered_at,
       o.customer_id, i.seller_id, i.variant_id, i.offer_id,
       o.session_id, o.utm_source, o.shipping_city, o.shipping_state,
       o.order_status, i.item_status, pay.payment_method, pay.payment_status,
       i.quantity, i.unit_price,
       CAST(i.quantity * i.unit_price AS DECIMAL(18,2)) AS gmv,
       CAST(CASE WHEN o.gross_amount > 0
                 THEN o.discount_amount * (i.quantity * i.unit_price) / o.gross_amount
                 ELSE 0 END AS DECIMAL(18,2)) AS discount_amount,
       i.commission_fee,
       CAST(COALESCE(po.net_payout_amount, i.quantity * i.unit_price - i.commission_fee) AS DECIMAL(18,2)) AS net_seller_payout,
       po.payout_status,
       s.courier_partner, s.shipped_at, s.delivered_at,
       COALESCE(s.sla_breached, FALSE) AS sla_breached,
       o.order_status = 'CANCELLED' AS is_cancelled,
       s.delivered_at IS NOT NULL AS is_delivered,
       i.item_status IN ('RETURN_REQUESTED', 'RETURNED') AS is_returned,
       r.return_reason, r.refund_amount
FROM silver.order_items i
JOIN silver.orders o ON o.order_id = i.order_id
LEFT JOIN silver.payments pay ON pay.order_id = i.order_id
LEFT JOIN silver.shipments s ON s.order_item_id = i.order_item_id
LEFT JOIN silver.seller_payouts po ON po.order_item_id = i.order_item_id
LEFT JOIN silver.returns_refunds r ON r.order_item_id = i.order_item_id;

-- One row per clickstream session, with the orders placed in it.
-- A session belongs to the day of its first event. Revenue counts non-cancelled orders only.
CREATE OR REPLACE VIEW gold.v_fact_sessions AS
WITH sessions AS (
  SELECT session_id, min(event_date) AS session_date, max(utm_source) AS utm_source,
         max(CASE WHEN event_type = 'search' THEN 1 ELSE 0 END) AS did_search,
         max(CASE WHEN event_type = 'view_item' THEN 1 ELSE 0 END) AS did_view,
         max(CASE WHEN event_type = 'add_to_cart' THEN 1 ELSE 0 END) AS did_add_to_cart,
         max(CASE WHEN event_type = 'checkout_start' THEN 1 ELSE 0 END) AS did_checkout,
         count(*) AS events, min(event_ts) AS first_event_at, max(event_ts) AS last_event_at
  FROM silver.clickstream_events GROUP BY session_id
),
session_orders AS (
  SELECT session_id, count(*) AS orders,
         sum(CASE WHEN order_status <> 'CANCELLED' THEN net_amount ELSE 0 END) AS revenue
  FROM silver.orders WHERE session_id IS NOT NULL GROUP BY session_id
)
SELECT s.session_id, s.session_date, s.utm_source, s.did_search, s.did_view, s.did_add_to_cart, s.did_checkout,
       s.events, s.first_event_at, s.last_event_at,
       COALESCE(o.orders, 0) AS orders,
       CAST(COALESCE(o.revenue, 0) AS DECIMAL(18,2)) AS revenue
FROM sessions s LEFT JOIN session_orders o ON o.session_id = s.session_id;

-- =====================================================================
-- 2. Tables (created empty on the first run, then only merged into)
-- =====================================================================
CREATE TABLE IF NOT EXISTS gold._watermark (processed_until TIMESTAMP, finished_at TIMESTAMP);

CREATE TABLE IF NOT EXISTS gold.dim_sellers CLUSTER BY (seller_id) AS
SELECT * FROM gold.v_dim_sellers WHERE false;

CREATE TABLE IF NOT EXISTS gold.dim_customers CLUSTER BY (customer_id) AS
SELECT * FROM gold.v_dim_customers WHERE false;

CREATE TABLE IF NOT EXISTS gold.dim_products_variants AS
SELECT * FROM gold.v_dim_products_variants WHERE false;

CREATE TABLE IF NOT EXISTS gold.fact_order_items CLUSTER BY (order_date, seller_id) AS
SELECT * FROM gold.v_fact_order_items WHERE false;

CREATE TABLE IF NOT EXISTS gold.fact_sessions CLUSTER BY (session_date, session_id) AS
SELECT * FROM gold.v_fact_sessions WHERE false;

-- The two aggregates are calculated from Gold tables, so their views come after those tables.
CREATE OR REPLACE VIEW gold.v_agg_seller_scorecard AS
WITH item_stats AS (
  SELECT seller_id,
         count(*) AS order_lines,
         sum(gmv) AS gmv,
         sum(commission_fee) AS commission_fee,
         sum(CASE WHEN is_cancelled THEN 1 ELSE 0 END) AS cancelled_lines,
         sum(CASE WHEN is_delivered THEN 1 ELSE 0 END) AS delivered_lines,
         sum(CASE WHEN is_delivered AND sla_breached THEN 1 ELSE 0 END) AS sla_breached_lines,
         sum(CASE WHEN is_returned THEN 1 ELSE 0 END) AS returned_lines,
         sum(CASE WHEN payout_status = 'PROCESSED' THEN net_seller_payout ELSE 0 END) AS total_net_payout
  FROM gold.fact_order_items GROUP BY seller_id
),
review_stats AS (
  SELECT seller_id, count(*) AS review_count, avg(rating) AS avg_review_rating
  FROM silver.product_reviews GROUP BY seller_id
)
SELECT d.seller_id, d.business_name, d.seller_tier, d.warehouse_city,
       COALESCE(i.order_lines, 0) AS order_lines,
       COALESCE(i.gmv, 0) AS gmv,
       COALESCE(i.commission_fee, 0) AS commission_fee,
       round(100.0 * i.cancelled_lines / NULLIF(i.order_lines, 0), 2) AS cancellation_rate_pct,
       round(100.0 * i.sla_breached_lines / NULLIF(i.delivered_lines, 0), 2) AS sla_breach_pct,
       round(100.0 * i.returned_lines / NULLIF(i.delivered_lines, 0), 2) AS return_rate_pct,
       round(r.avg_review_rating, 2) AS avg_review_rating,
       COALESCE(r.review_count, 0) AS review_count,
       COALESCE(i.total_net_payout, 0) AS total_net_payout
FROM gold.dim_sellers d
LEFT JOIN item_stats i ON i.seller_id = d.seller_id
LEFT JOIN review_stats r ON r.seller_id = d.seller_id;

-- Funnel conversion and ROAS by day and traffic source.
-- ROAS = revenue from non-cancelled orders / ad spend for that source and day.
CREATE OR REPLACE VIEW gold.v_agg_funnel_conversion AS
WITH daily AS (
  SELECT session_date, utm_source,
         count(*) AS sessions,
         sum(did_search) AS sessions_with_search,
         sum(did_view) AS sessions_with_view,
         sum(did_add_to_cart) AS sessions_with_add_to_cart,
         sum(did_checkout) AS sessions_with_checkout,
         count_if(orders > 0) AS sessions_with_order,
         sum(orders) AS orders,
         sum(revenue) AS revenue
  FROM gold.fact_sessions
  GROUP BY session_date, utm_source
)
SELECT d.session_date, d.utm_source, d.sessions, d.sessions_with_search, d.sessions_with_view,
       d.sessions_with_add_to_cart, d.sessions_with_checkout, d.sessions_with_order, d.orders,
       CAST(d.revenue AS DECIMAL(18,2)) AS revenue,
       round(100.0 * d.sessions_with_add_to_cart / NULLIF(d.sessions, 0), 2) AS add_to_cart_rate_pct,
       round(100.0 * d.sessions_with_order / NULLIF(d.sessions, 0), 2) AS session_to_order_rate_pct,
       m.spend_amount AS ad_spend,
       round(d.revenue / NULLIF(m.spend_amount, 0), 2) AS roas
FROM daily d
LEFT JOIN silver.marketing_spend m ON m.spend_date = d.session_date AND m.utm_source = d.utm_source;

CREATE TABLE IF NOT EXISTS gold.agg_seller_scorecard CLUSTER BY (seller_id) AS
SELECT * FROM gold.v_agg_seller_scorecard WHERE false;

CREATE TABLE IF NOT EXISTS gold.agg_funnel_conversion AS
SELECT * FROM gold.v_agg_funnel_conversion WHERE false;

-- =====================================================================
-- 3. Window of this run: Silver rows with low < load time <= high
-- =====================================================================
CREATE OR REPLACE TABLE gold._run_window AS
WITH previous AS (
  SELECT COALESCE(max(processed_until), TIMESTAMP'1970-01-01 00:00:00') AS low FROM gold._watermark
),
newest AS (
  SELECT max(ts) AS high FROM (
    SELECT max(_merged_at) AS ts FROM silver.sellers
    UNION ALL SELECT max(_merged_at) FROM silver.customers
    UNION ALL SELECT max(_merged_at) FROM silver.customer_addresses
    UNION ALL SELECT max(_merged_at) FROM silver.categories
    UNION ALL SELECT max(_merged_at) FROM silver.products
    UNION ALL SELECT max(_merged_at) FROM silver.product_variants
    UNION ALL SELECT max(_merged_at) FROM silver.orders
    UNION ALL SELECT max(_merged_at) FROM silver.order_items
    UNION ALL SELECT max(_merged_at) FROM silver.payments
    UNION ALL SELECT max(_merged_at) FROM silver.shipments
    UNION ALL SELECT max(_merged_at) FROM silver.seller_payouts
    UNION ALL SELECT max(_merged_at) FROM silver.returns_refunds
    UNION ALL SELECT max(_merged_at) FROM silver.product_reviews
    UNION ALL SELECT max(_merged_at) FROM silver.marketing_spend
    UNION ALL SELECT max(_loaded_at) FROM silver.clickstream_events
  )
)
SELECT p.low, GREATEST(p.low, COALESCE(n.high, p.low)) AS high
FROM previous p CROSS JOIN newest n;

-- =====================================================================
-- 4. Dimensions
-- =====================================================================
CREATE OR REPLACE TABLE gold._changed_sellers AS
SELECT s.seller_id FROM silver.sellers s CROSS JOIN gold._run_window w
WHERE s._merged_at > w.low AND s._merged_at <= w.high;

MERGE INTO gold.dim_sellers AS t
USING (SELECT * FROM gold.v_dim_sellers
       WHERE seller_id IN (SELECT seller_id FROM gold._changed_sellers)) AS s
ON t.seller_id = s.seller_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;

CREATE OR REPLACE TABLE gold._changed_customers AS
SELECT c.customer_id FROM silver.customers c CROSS JOIN gold._run_window w
WHERE c._merged_at > w.low AND c._merged_at <= w.high
UNION
SELECT a.customer_id FROM silver.customer_addresses a CROSS JOIN gold._run_window w
WHERE a._merged_at > w.low AND a._merged_at <= w.high;

MERGE INTO gold.dim_customers AS t
USING (SELECT * FROM gold.v_dim_customers
       WHERE customer_id IN (SELECT customer_id FROM gold._changed_customers)) AS s
ON t.customer_id = s.customer_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;

-- A variant changes when the variant itself, its product, its category or the parent category changes.
CREATE OR REPLACE TABLE gold._changed_variants AS
SELECT v.variant_id
FROM silver.product_variants v
JOIN silver.products p ON p.product_id = v.product_id
JOIN silver.categories c ON c.category_id = p.category_id
LEFT JOIN silver.categories pc ON pc.category_id = c.parent_category_id
CROSS JOIN gold._run_window w
WHERE (v._merged_at > w.low AND v._merged_at <= w.high)
   OR (p._merged_at > w.low AND p._merged_at <= w.high)
   OR (c._merged_at > w.low AND c._merged_at <= w.high)
   OR (pc._merged_at > w.low AND pc._merged_at <= w.high);

MERGE INTO gold.dim_products_variants AS t
USING (SELECT * FROM gold.v_dim_products_variants
       WHERE variant_id IN (SELECT variant_id FROM gold._changed_variants)) AS s
ON t.variant_id = s.variant_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;

-- =====================================================================
-- 5. Fact: order lines
-- A line changes when the line, its order, its payment, shipment, payout or return changes.
-- =====================================================================
CREATE OR REPLACE TABLE gold._changed_order_items AS
SELECT i.order_item_id FROM silver.order_items i CROSS JOIN gold._run_window w
WHERE i._merged_at > w.low AND i._merged_at <= w.high
UNION
SELECT i.order_item_id FROM silver.order_items i
JOIN silver.orders o ON o.order_id = i.order_id CROSS JOIN gold._run_window w
WHERE o._merged_at > w.low AND o._merged_at <= w.high
UNION
SELECT i.order_item_id FROM silver.order_items i
JOIN silver.payments p ON p.order_id = i.order_id CROSS JOIN gold._run_window w
WHERE p._merged_at > w.low AND p._merged_at <= w.high
UNION
SELECT s.order_item_id FROM silver.shipments s CROSS JOIN gold._run_window w
WHERE s._merged_at > w.low AND s._merged_at <= w.high
UNION
SELECT po.order_item_id FROM silver.seller_payouts po CROSS JOIN gold._run_window w
WHERE po._merged_at > w.low AND po._merged_at <= w.high
UNION
SELECT r.order_item_id FROM silver.returns_refunds r CROSS JOIN gold._run_window w
WHERE r._merged_at > w.low AND r._merged_at <= w.high;

MERGE INTO gold.fact_order_items AS t
USING (SELECT * FROM gold.v_fact_order_items
       WHERE order_item_id IN (SELECT order_item_id FROM gold._changed_order_items)) AS s
ON t.order_item_id = s.order_item_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;

-- =====================================================================
-- 6. Seller scorecard: recalculated only for sellers with changed lines, reviews or details
-- =====================================================================
CREATE OR REPLACE TABLE gold._changed_scorecard_sellers AS
SELECT seller_id FROM gold._changed_sellers
UNION
SELECT f.seller_id FROM gold.fact_order_items f
WHERE f.order_item_id IN (SELECT order_item_id FROM gold._changed_order_items)
UNION
SELECT r.seller_id FROM silver.product_reviews r CROSS JOIN gold._run_window w
WHERE r._merged_at > w.low AND r._merged_at <= w.high;

MERGE INTO gold.agg_seller_scorecard AS t
USING (SELECT * FROM gold.v_agg_seller_scorecard
       WHERE seller_id IN (SELECT seller_id FROM gold._changed_scorecard_sellers)) AS s
ON t.seller_id = s.seller_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;

-- =====================================================================
-- 7. Fact: sessions. A session changes when it gets new events or one of its orders changes.
-- =====================================================================
CREATE OR REPLACE TABLE gold._changed_sessions AS
SELECT e.session_id FROM silver.clickstream_events e CROSS JOIN gold._run_window w
WHERE e._loaded_at > w.low AND e._loaded_at <= w.high
UNION
SELECT o.session_id FROM silver.orders o CROSS JOIN gold._run_window w
WHERE o.session_id IS NOT NULL AND o._merged_at > w.low AND o._merged_at <= w.high;

-- Days whose funnel numbers must be recalculated. The first part runs before the session merge so
-- that it captures the old day of a session whose first event moved to an earlier day.
CREATE OR REPLACE TABLE gold._changed_funnel_dates AS
SELECT s.session_date FROM gold.fact_sessions s
WHERE s.session_id IN (SELECT session_id FROM gold._changed_sessions)
UNION
SELECT m.spend_date FROM silver.marketing_spend m CROSS JOIN gold._run_window w
WHERE m._merged_at > w.low AND m._merged_at <= w.high;

MERGE INTO gold.fact_sessions AS t
USING (SELECT * FROM gold.v_fact_sessions
       WHERE session_id IN (SELECT session_id FROM gold._changed_sessions)) AS s
ON t.session_id = s.session_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;

INSERT INTO gold._changed_funnel_dates
SELECT DISTINCT s.session_date FROM gold.fact_sessions s
WHERE s.session_id IN (SELECT session_id FROM gold._changed_sessions);

-- =====================================================================
-- 8. Funnel: recalculated only for the changed days.
-- The source also carries the existing rows of those days that no longer have any session
-- (flagged _gone), so one MERGE both refreshes and removes rows.
-- =====================================================================
MERGE INTO gold.agg_funnel_conversion AS t
USING (
  WITH days AS (SELECT DISTINCT session_date FROM gold._changed_funnel_dates),
  fresh AS (
    SELECT v.* FROM gold.v_agg_funnel_conversion v WHERE v.session_date IN (SELECT session_date FROM days)
  )
  SELECT f.*, false AS _gone FROM fresh f
  UNION ALL
  SELECT o.*, true AS _gone FROM gold.agg_funnel_conversion o
  WHERE o.session_date IN (SELECT session_date FROM days)
    AND NOT EXISTS (SELECT 1 FROM fresh f
                    WHERE f.session_date = o.session_date AND f.utm_source <=> o.utm_source)
) AS s
ON t.session_date = s.session_date AND t.utm_source <=> s.utm_source
WHEN MATCHED AND s._gone THEN DELETE
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED AND NOT s._gone THEN INSERT *;

-- =====================================================================
-- 9. Save progress (last, so a failed run is repeated in full) and report
-- =====================================================================
INSERT INTO gold._watermark
SELECT high, current_timestamp() FROM gold._run_window;

SELECT 'window start' AS item, CAST(low AS STRING) AS value FROM gold._run_window
UNION ALL SELECT 'window end', CAST(high AS STRING) FROM gold._run_window
UNION ALL SELECT 'changed sellers', CAST(count(*) AS STRING) FROM gold._changed_sellers
UNION ALL SELECT 'changed customers', CAST(count(*) AS STRING) FROM gold._changed_customers
UNION ALL SELECT 'changed variants', CAST(count(*) AS STRING) FROM gold._changed_variants
UNION ALL SELECT 'changed order lines', CAST(count(*) AS STRING) FROM gold._changed_order_items
UNION ALL SELECT 'changed scorecard sellers', CAST(count(*) AS STRING) FROM gold._changed_scorecard_sellers
UNION ALL SELECT 'changed sessions', CAST(count(*) AS STRING) FROM gold._changed_sessions
UNION ALL SELECT 'changed funnel days', CAST(count(DISTINCT session_date) AS STRING) FROM gold._changed_funnel_dates;
