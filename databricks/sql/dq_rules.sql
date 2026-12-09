-- Data quality rules for the Silver layer. This file is the source of truth: edit it and re-run.
-- Local:  python databricks/run_sql.py databricks/sql/dq_rules.sql
--
-- rule_sql  a condition a GOOD row satisfies, using the Silver column names of target_table
--           (clickstream rules may also use kafka_timestamp). A row where it is false or NULL fails.
-- action    quarantine = the row goes to dq.quarantine and is not loaded into Silver
--           warn       = the row is loaded, the failure is only counted in dq.results
-- A rule removed from this file stays in the table: set is_active to false here to switch it off.

USE CATALOG workspace;

MERGE INTO dq.validation_rules AS t
USING (
  SELECT * FROM VALUES
    ('CE01', 'clickstream_events', 'event_id_present',   "event_id IS NOT NULL", 'quarantine', true),
    ('CE02', 'clickstream_events', 'event_ts_valid',     "event_ts IS NOT NULL", 'quarantine', true),
    ('CE03', 'clickstream_events', 'known_event_type',   "event_type IN ('session_start', 'search', 'view_item', 'add_to_cart', 'checkout_start')", 'quarantine', true),
    ('CE04', 'clickstream_events', 'session_id_present', "session_id IS NOT NULL", 'quarantine', true),
    ('CE05', 'clickstream_events', 'not_from_future',    "event_ts <= kafka_timestamp + INTERVAL 5 MINUTES", 'warn', true),
    ('CE06', 'clickstream_events', 'price_not_negative', "price IS NULL OR price >= 0", 'warn', true),

    ('OR01', 'orders', 'customer_id_present',  "customer_id IS NOT NULL", 'quarantine', true),
    ('OR02', 'orders', 'known_order_status',   "order_status IN ('CREATED', 'CONFIRMED', 'PARTIALLY_SHIPPED', 'DELIVERED', 'CANCELLED')", 'quarantine', true),
    ('OR03', 'orders', 'amounts_not_negative', "gross_amount >= 0 AND discount_amount >= 0 AND net_amount >= 0", 'quarantine', true),
    ('OR04', 'orders', 'net_equals_gross_minus_discount', "net_amount = gross_amount - discount_amount", 'warn', true),
    ('OR05', 'orders', 'closed_after_created', "closed_at IS NULL OR closed_at >= created_at", 'warn', true),

    ('OI01', 'order_items', 'order_and_seller_present', "order_id IS NOT NULL AND seller_id IS NOT NULL", 'quarantine', true),
    ('OI02', 'order_items', 'quantity_positive',        "quantity > 0", 'quarantine', true),
    ('OI03', 'order_items', 'unit_price_not_negative',  "unit_price >= 0", 'quarantine', true),
    ('OI04', 'order_items', 'commission_within_line_value', "commission_fee >= 0 AND commission_fee <= quantity * unit_price", 'warn', true)
  AS rules (rule_id, target_table, rule_name, rule_sql, action, is_active)
) AS s
ON t.rule_id = s.rule_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;

SELECT * FROM dq.validation_rules ORDER BY rule_id;
