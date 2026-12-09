"""Gold: star schema and business scorecards, updated incrementally with Delta Change Data Feed.

The Silver tables have Change Data Feed (CDF) enabled, so Delta records every inserted or updated
row by table version. One run:
  1. For each Silver table Gold depends on, compare the last version Gold processed
     (gold._cdf_progress) with the table's current version, and build the query that returns the
     rows changed in between: table_changes(...) normally, the whole table on the first run,
     nothing when the version has not moved.
  2. List the keys those rows touch (gold._changed_* tables): for example an order line changes
     when the line, its order, its payment, shipment, payout or return changes.
  3. MERGE each Gold table from its defining query (GOLD_QUERIES below), limited to those keys.
     Aggregates are recalculated only for the affected sellers and days.
  4. Save the versions read. This happens last, so a failed run is repeated by the next one
     (every MERGE is safe to repeat).

Versions are exact: a Silver commit is either fully included in a run or left for the next one,
so Silver may write while Gold runs.

Dimensions hold current state only; the history of prices, seller tiers and addresses is in the
silver.*_history tables (SCD Type 2). A deleted address is ignored when picking a customer's city.
Time is compressed in the simulator, so order-to-delivery durations are minutes, not days.

Run:           python databricks/pipeline/gold.py
Check:         python databricks/pipeline/gold.py --check
               (compares every Gold table with a full recalculation; changes nothing)
Full refresh:  TRUNCATE TABLE workspace.gold._cdf_progress;  then run.
Workspace:     task `gold` of the job created by databricks/ops/create_job.py.
"""
import os
import sys
import time

# common.py is one folder up. Inside a Databricks job __file__ is not defined; the working directory is this folder.
HERE = os.path.dirname(os.path.abspath(__file__)) if "__file__" in globals() else os.getcwd()
sys.path.insert(0, os.path.dirname(HERE))
from common import CATALOG, get_spark, pipeline_run  # noqa: E402

spark = None  # set in main()
SILVER = f"{CATALOG}.silver"
PROGRESS = f"{CATALOG}.gold._cdf_progress"

# Every Silver table Gold reads changes from.
SOURCES = [
    "sellers", "customers", "customer_addresses", "categories", "products", "product_variants",
    "orders", "order_items", "payments", "shipments", "seller_payouts", "returns_refunds",
    "product_reviews", "marketing_spend", "clickstream_events",
]

# ---------------------------------------------------------------------------
# Business logic: the query that defines each Gold table, written once.
# Listed in build order (the two aggregates read the Gold tables above them).
# ---------------------------------------------------------------------------
GOLD_QUERIES = {
    "dim_sellers": """
        SELECT seller_id, business_name, gstin, seller_tier, commission_rate, warehouse_city, warehouse_state,
               rating AS seller_rating, account_status, onboarded_at
        FROM silver.sellers""",

    "dim_customers": """
        WITH primary_address AS (
          SELECT customer_id, city, state, city_tier, pincode,
                 row_number() OVER (PARTITION BY customer_id
                                    ORDER BY CASE address_type WHEN 'HOME' THEN 0 ELSE 1 END, address_id) AS rn
          FROM silver.customer_addresses
          WHERE NOT COALESCE(_is_deleted, false)
        )
        SELECT c.customer_id, c.full_name, c.email, c.phone, c.loyalty_segment, c.acquisition_channel, c.created_at,
               a.city, a.state, a.city_tier, a.pincode
        FROM silver.customers c
        LEFT JOIN primary_address a ON a.customer_id = c.customer_id AND a.rn = 1""",

    "dim_products_variants": """
        SELECT v.variant_id, v.sku_code, v.color, v.size, v.weight_grams,
               p.product_id, p.product_name, p.brand, p.base_mrp,
               c.category_id, c.category_name, pc.category_name AS parent_category_name
        FROM silver.product_variants v
        JOIN silver.products p ON p.product_id = v.product_id
        JOIN silver.categories c ON c.category_id = p.category_id
        LEFT JOIN silver.categories pc ON pc.category_id = c.parent_category_id""",

    # One row per order line. The order-level discount is shared across lines in proportion to line value.
    "fact_order_items": """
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
        LEFT JOIN silver.returns_refunds r ON r.order_item_id = i.order_item_id""",

    # One row per clickstream session, with the orders placed in it.
    # A session belongs to the day of its first event. Revenue counts non-cancelled orders only.
    "fact_sessions": """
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
        FROM sessions s LEFT JOIN session_orders o ON o.session_id = s.session_id""",

    "agg_seller_scorecard": """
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
        LEFT JOIN review_stats r ON r.seller_id = d.seller_id""",

    # Funnel conversion and ROAS by day and traffic source.
    # ROAS = revenue from non-cancelled orders / ad spend for that source and day.
    "agg_funnel_conversion": """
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
        LEFT JOIN silver.marketing_spend m ON m.spend_date = d.session_date AND m.utm_source = d.utm_source""",
}

CLUSTER_BY = {
    "dim_sellers": "seller_id", "dim_customers": "customer_id", "fact_order_items": "order_date, seller_id",
    "fact_sessions": "session_date, session_id", "agg_seller_scorecard": "seller_id",
}


def run(label, sql):
    started = time.time()
    result = spark.sql(sql).collect()
    print(f"  {label}  ({time.time() - started:.1f}s)")
    if result and "num_affected_rows" in result[0].asDict():
        WRITTEN[0] += result[0]["num_affected_rows"]
    return result


WRITTEN = [0]   # rows inserted, updated or deleted by this run's MERGEs


# ---------------------------------------------------------------------------
# Step 1: which Silver rows changed since the last Gold run (Change Data Feed)
# ---------------------------------------------------------------------------
def changed_rows():
    """Returns ({table: query for its changed rows}, {table: version read})."""
    spark.sql(f"CREATE TABLE IF NOT EXISTS {PROGRESS} (source STRING, last_version BIGINT)").collect()
    done = {r.source: r.last_version for r in spark.table(PROGRESS).collect()}
    current = {r.source: r.version for r in spark.sql(" UNION ALL ".join(
        f"SELECT '{t}' AS source, max(version) AS version FROM (DESCRIBE HISTORY {SILVER}.{t})" for t in SOURCES
    )).collect()}

    queries = {}
    print(f"  {'silver table':22}{'last read':>10}{'current':>9}  reading")
    for table in SOURCES:
        last, version = done.get(table), current[table]
        if last is None:        # first run or full refresh: every row counts as changed
            queries[table], note = f"SELECT * FROM {SILVER}.{table} VERSION AS OF {version}", "whole table"
        elif last >= version:   # version has not moved: nothing changed
            queries[table], note = f"SELECT * FROM {SILVER}.{table} WHERE false", "nothing new"
        else:                   # the rows inserted or updated after the last version read
            queries[table] = (f"SELECT * FROM table_changes('{SILVER}.{table}', {last + 1}, {version}) "
                              f"WHERE _change_type IN ('insert', 'update_postimage')")
            note = f"changes in versions {last + 1} to {version}"
        print(f"  {table:22}{'-' if last is None else last:>10}{version:>9}  {note}")
    return queries, current


def save_progress(versions):
    values = ", ".join(f"('{table}', {version})" for table, version in versions.items())
    spark.sql(f"""
        MERGE INTO {PROGRESS} AS t
        USING (SELECT * FROM VALUES {values} AS v(source, last_version)) AS s
        ON t.source = s.source
        WHEN MATCHED THEN UPDATE SET t.last_version = s.last_version
        WHEN NOT MATCHED THEN INSERT (source, last_version) VALUES (s.source, s.last_version)
    """).collect()


# ---------------------------------------------------------------------------
# Steps 2 and 3: changed keys, then MERGE only those keys
# ---------------------------------------------------------------------------
def create_tables():
    """Create each Gold table empty, with the columns of its query, if it does not exist yet."""
    for table, query in GOLD_QUERIES.items():
        cluster = f"CLUSTER BY ({CLUSTER_BY[table]})" if table in CLUSTER_BY else ""
        spark.sql(f"CREATE TABLE IF NOT EXISTS gold.{table} {cluster} AS SELECT * FROM ({query}) WHERE false").collect()


def stage_keys(name, sql):
    run(f"gold._changed_{name}", f"CREATE OR REPLACE TABLE gold._changed_{name} AS {sql}")


def merge(table, key, keys_table):
    """Recalculate the rows of `table` whose key is in `keys_table` and merge them in."""
    run(f"MERGE gold.{table}", f"""
        MERGE INTO gold.{table} AS t
        USING (SELECT * FROM ({GOLD_QUERIES[table]})
               WHERE {key} IN (SELECT {key} FROM gold._changed_{keys_table})) AS s
        ON t.{key} = s.{key}
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *""")


def refresh(chg):
    """`chg[table]` is the query returning the changed rows of that Silver table."""
    # --- Dimensions
    stage_keys("sellers", f"SELECT seller_id FROM ({chg['sellers']})")
    merge("dim_sellers", "seller_id", "sellers")

    stage_keys("customers", f"""
        SELECT customer_id FROM ({chg['customers']})
        UNION
        SELECT customer_id FROM ({chg['customer_addresses']})""")
    merge("dim_customers", "customer_id", "customers")

    # A variant changes when the variant itself, its product, its category or the parent category changes.
    stage_keys("variants", f"""
        SELECT variant_id FROM ({chg['product_variants']})
        UNION
        SELECT v.variant_id FROM silver.product_variants v
        WHERE v.product_id IN (SELECT product_id FROM ({chg['products']}))
        UNION
        SELECT v.variant_id FROM silver.product_variants v
        JOIN silver.products p ON p.product_id = v.product_id
        JOIN silver.categories c ON c.category_id = p.category_id
        JOIN ({chg['categories']}) cc ON cc.category_id IN (c.category_id, c.parent_category_id)""")
    merge("dim_products_variants", "variant_id", "variants")

    # --- Fact: order lines.
    # A line changes when the line, its order, its payment, shipment, payout or return changes.
    stage_keys("order_items", f"""
        SELECT order_item_id FROM ({chg['order_items']})
        UNION
        SELECT i.order_item_id FROM silver.order_items i JOIN ({chg['orders']}) o ON o.order_id = i.order_id
        UNION
        SELECT i.order_item_id FROM silver.order_items i JOIN ({chg['payments']}) p ON p.order_id = i.order_id
        UNION
        SELECT order_item_id FROM ({chg['shipments']})
        UNION
        SELECT order_item_id FROM ({chg['seller_payouts']})
        UNION
        SELECT order_item_id FROM ({chg['returns_refunds']})""")
    merge("fact_order_items", "order_item_id", "order_items")

    # --- Seller scorecard: only sellers with changed lines, reviews or details.
    stage_keys("scorecard_sellers", f"""
        SELECT seller_id FROM gold._changed_sellers
        UNION
        SELECT f.seller_id FROM gold.fact_order_items f
        WHERE f.order_item_id IN (SELECT order_item_id FROM gold._changed_order_items)
        UNION
        SELECT seller_id FROM ({chg['product_reviews']})""")
    merge("agg_seller_scorecard", "seller_id", "scorecard_sellers")

    # --- Fact: sessions. A session changes when it gets new events or one of its orders changes.
    stage_keys("sessions", f"""
        SELECT session_id FROM ({chg['clickstream_events']})
        UNION
        SELECT session_id FROM ({chg['orders']}) WHERE session_id IS NOT NULL""")

    # Days whose funnel numbers must be recalculated. The first part runs before the session merge so
    # that it captures the old day of a session whose first event moved to an earlier day.
    stage_keys("funnel_dates", f"""
        SELECT s.session_date FROM gold.fact_sessions s
        WHERE s.session_id IN (SELECT session_id FROM gold._changed_sessions)
        UNION
        SELECT spend_date FROM ({chg['marketing_spend']})""")
    merge("fact_sessions", "session_id", "sessions")
    run("gold._changed_funnel_dates (new days)", """
        INSERT INTO gold._changed_funnel_dates
        SELECT DISTINCT s.session_date FROM gold.fact_sessions s
        WHERE s.session_id IN (SELECT session_id FROM gold._changed_sessions)""")

    # --- Funnel: only the changed days. The source also carries the existing rows of those days
    # that no longer have any session (flagged _gone), so one MERGE both refreshes and removes rows.
    run("MERGE gold.agg_funnel_conversion", f"""
        MERGE INTO gold.agg_funnel_conversion AS t
        USING (
          WITH days AS (SELECT DISTINCT session_date FROM gold._changed_funnel_dates),
          fresh AS (
            SELECT * FROM ({GOLD_QUERIES['agg_funnel_conversion']})
            WHERE session_date IN (SELECT session_date FROM days)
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
        WHEN NOT MATCHED AND NOT s._gone THEN INSERT *""")


def report():
    rows = spark.sql("""
        SELECT 1 AS n, 'sellers' AS item, count(*) AS keys FROM gold._changed_sellers
        UNION ALL SELECT 2, 'customers', count(*) FROM gold._changed_customers
        UNION ALL SELECT 3, 'product variants', count(*) FROM gold._changed_variants
        UNION ALL SELECT 4, 'order lines', count(*) FROM gold._changed_order_items
        UNION ALL SELECT 5, 'seller scorecards', count(*) FROM gold._changed_scorecard_sellers
        UNION ALL SELECT 6, 'sessions', count(*) FROM gold._changed_sessions
        UNION ALL SELECT 7, 'funnel days', count(DISTINCT session_date) FROM gold._changed_funnel_dates
        ORDER BY n""").collect()
    print("Recalculated in this run:")
    for row in rows:
        print(f"  {row.item:20}{row.keys:>8}")
    return sum(row.keys for row in rows)


def check():
    """Compare every Gold table with a full recalculation of its query. Changes nothing."""
    print(f"{'gold table':26}{'rows':>9}{'only in table':>15}{'only in full calc':>19}")
    clean = True
    # Columns with a mask (see sql/governance.sql) read differently depending on who runs the check,
    # so they are left out of the comparison.
    masked = {}
    for row in spark.sql("""SELECT table_name, column_name FROM information_schema.column_masks
                            WHERE table_schema = 'gold'""").collect():
        masked.setdefault(row.table_name, []).append(row.column_name)
    for table, query in GOLD_QUERIES.items():
        cols = "* EXCEPT ({})".format(", ".join(masked[table])) if table in masked else "*"
        rows = spark.table(f"gold.{table}").count()
        extra = spark.sql(f"SELECT {cols} FROM gold.{table} EXCEPT ALL SELECT {cols} FROM ({query})").count()
        missing = spark.sql(f"SELECT {cols} FROM ({query}) EXCEPT ALL SELECT {cols} FROM gold.{table}").count()
        clean = clean and extra == 0 and missing == 0
        print(f"{table:26}{rows:>9}{extra:>15}{missing:>19}")
    print("All Gold tables match a full recalculation." if clean else "DIFFERENCES FOUND (see above).")
    return clean


def main():
    global spark
    spark = get_spark()
    spark.sql(f"USE CATALOG {CATALOG}").collect()
    if "--check" in sys.argv:
        if not check():
            raise SystemExit(1)
        return
    with pipeline_run(spark, "gold") as run:
        spark.sql("CREATE SCHEMA IF NOT EXISTS gold").collect()
        print("Change Data Feed:")
        changes, versions = changed_rows()
        create_tables()
        print("Refresh:")
        refresh(changes)
        run["rows_read"] = report()
        run["rows_written"] = WRITTEN[0]
        save_progress(versions)
        print("Gold progress saved.")


if __name__ == "__main__":
    main()
