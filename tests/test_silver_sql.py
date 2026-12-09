"""SQL builders of the Silver and Gold scripts and the SQL file runner."""
from types import SimpleNamespace

import run_sql
from pyspark.sql.types import (BooleanType, DateType, DecimalType, DoubleType, LongType, StringType, StructField,
                               StructType, TimestampType)


def test_cast_expression(silver):
    assert silver.cast_expression(StructField("spend_date", DateType())) == \
        "date_from_unix_date(CAST(a.`spend_date` AS INT)) AS `spend_date`"
    assert silver.cast_expression(StructField("net_amount", DecimalType(18, 2))) == \
        "CAST(a.`net_amount` AS decimal(18,2)) AS `net_amount`"
    assert silver.cast_expression(StructField("created_at", TimestampType())) == \
        "CAST(a.`created_at` AS timestamp) AS `created_at`"


def test_new_source_columns_are_detected_with_safe_types(silver):
    inferred = [StructField("order_id", LongType()), StructField("gift_wrap", BooleanType()),
                StructField("tip", DoubleType()), StructField("note", StringType()),
                StructField("extras", StructType([StructField("a", LongType())]))]
    assert silver.new_source_columns(inferred, existing={"order_id"}) == [
        ("gift_wrap", "boolean"), ("tip", "double"), ("note", "string"), ("extras", "string")]
    assert silver.new_source_columns(inferred[:1], existing={"order_id"}) == []


def test_soft_delete_and_history_tables_are_consistent(silver):
    assert silver.SOFT_DELETE_TABLES <= set(silver.PRIMARY_KEYS)
    assert len(silver.SOFT_DELETE_TABLES) == 10 and "orders" not in silver.SOFT_DELETE_TABLES
    assert set(silver.HISTORY_TABLES) <= silver.SOFT_DELETE_TABLES
    assert set(silver.SOFT_DELETE_COLUMNS) <= set(silver.META_COLUMNS)


def test_history_merge_tracks_only_the_listed_columns(silver):
    sql = silver.history_merge_sql("seller_offers", "offer_id", ["offer_id", "offer_price", "updated_at"],
                                   casts="CAST(a.`offer_id` AS bigint) AS `offer_id`", json_schema="`offer_id` STRING",
                                   tracked=["offer_price"])
    assert "hash(`offer_price`)" in sql and "hash(`offer_price`, `updated_at`)" not in sql
    assert "ON t.`offer_id` = s.`offer_id` AND t._lsn = s._lsn" in sql
    assert "seller_offers_history" in sql


def test_deletes_sql_reads_the_key_from_before_image(silver):
    sql = silver.deletes_sql("b", "customer_addresses", "address_id")
    assert "get_json_object(before, '$.address_id')" in sql and "op = 'd'" in sql


def test_incremental_read_picks_the_right_range(silver):
    class Spark:
        def __init__(self, version, last):
            self.version, self.last = version, last

        def sql(self, text):
            value = self.version if "DESCRIBE HISTORY" in text else self.last
            return SimpleNamespace(first=lambda: SimpleNamespace(v=value))

    silver.spark = Spark(version=12, last=None)
    assert silver.new_bronze_rows("cdc", "b.t") == ("SELECT * FROM b.t VERSION AS OF 12", 12)
    silver.spark = Spark(version=12, last=12)
    assert silver.new_bronze_rows("cdc", "b.t") == (None, 12)
    silver.spark = Spark(version=12, last=9)
    sql, version = silver.new_bronze_rows("cdc", "b.t")
    assert "table_changes('b.t', 10, 12)" in sql and version == 12


def test_gold_tables_have_a_query_and_known_sources(gold):
    assert list(gold.GOLD_QUERIES) == ["dim_sellers", "dim_customers", "dim_products_variants", "fact_order_items",
                                       "fact_sessions", "agg_seller_scorecard", "agg_funnel_conversion"]
    for table in gold.CLUSTER_BY:
        assert table in gold.GOLD_QUERIES
    assert "_is_deleted" in gold.GOLD_QUERIES["dim_customers"]


def test_sql_file_is_split_into_statements():
    text = "-- comment\nUSE CATALOG workspace;\n\nSELECT 1;\nSELECT 'a;b' AS x;\n"
    assert run_sql.statements(text) == ["USE CATALOG workspace", "SELECT 1", "SELECT 'a;b' AS x;"]
