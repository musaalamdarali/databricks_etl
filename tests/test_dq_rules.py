"""The rule file, the simulator's defects and the Silver quality check must agree with each other."""
from types import SimpleNamespace
from unittest.mock import MagicMock

import simulator


def test_rule_file_is_well_formed(rules, silver):
    assert len(rules) == 15
    ids = [r["rule_id"] for r in rules]
    assert len(ids) == len(set(ids)), "rule ids must be unique"
    known_tables = set(silver.PRIMARY_KEYS) | {"clickstream_events"}
    for rule in rules:
        assert rule["action"] in ("quarantine", "warn"), rule
        assert rule["target_table"] in known_tables, rule
        assert rule["rule_sql"].strip(), rule


def test_simulator_breaks_every_rule_and_only_known_rules(rules):
    simulated = set(simulator.CLICK_DEFECTS + simulator.ORDER_DEFECTS + simulator.ITEM_DEFECTS)
    assert simulated == {r["rule_id"] for r in rules}


def fake_spark(failures):
    """A stand-in for Spark: `failures` maps a fragment of rule SQL to its failing row count,
    or to an Exception to raise when that rule is evaluated."""
    spark, statements = MagicMock(), []

    def sql(text, *args, **kwargs):
        statements.append(text)
        result = MagicMock()
        if "SELECT count(*) AS n" in text:
            for fragment, outcome in failures.items():
                if fragment in text:
                    if isinstance(outcome, Exception):
                        raise outcome
                    result.first.return_value = SimpleNamespace(n=outcome)
                    return result
            result.first.return_value = SimpleNamespace(n=0)
        return result

    spark.sql.side_effect = sql
    spark.table.return_value.count.return_value = 100
    return spark, statements


def rule(rule_id, rule_sql, action):
    return SimpleNamespace(rule_id=rule_id, target_table="orders", rule_name=rule_id.lower(), rule_sql=rule_sql, action=action)


def run_check(silver, table_rules, failures):
    spark, statements = fake_spark(failures)
    silver.spark, silver.RULES = spark, {"orders": table_rules}
    passed_sql = silver.check_quality("orders", "SELECT 1", key="order_id")
    results = {row[2]: row for row in spark.createDataFrame.call_args[0][0]}
    return passed_sql, statements, results


def test_no_rules_means_no_staging(silver):
    silver.spark, silver.RULES = MagicMock(), {}
    assert silver.check_quality("orders", "SELECT 1", key="order_id") == "SELECT 1"
    silver.spark.sql.assert_not_called()


def test_quarantine_rule_keeps_failed_rows_out_and_writes_quarantine(silver):
    passed_sql, statements, results = run_check(
        silver, [rule("R1", "amount >= 0", "quarantine"), rule("R2", "a = b", "warn")], {"amount >= 0": 3, "a = b": 5})
    assert results["R1"][5] == "quarantined" and results["R1"][7] == 3
    assert results["R2"][5] == "warned" and results["R2"][7] == 5
    assert "COALESCE((amount >= 0), false)" in passed_sql       # only the quarantine rule filters rows
    assert "a = b" not in passed_sql
    quarantine = [s for s in statements if "MERGE INTO" in s and ".quarantine" in s]
    assert len(quarantine) == 1 and "'R1'" in quarantine[0] and "'R2'" in quarantine[0]


def test_warn_only_failures_load_every_row(silver):
    passed_sql, statements, results = run_check(silver, [rule("R2", "a = b", "warn")], {"a = b": 5})
    assert results["R2"][5] == "warned"
    assert passed_sql.endswith("WHERE true")
    assert not [s for s in statements if ".quarantine" in s]


def test_broken_rule_is_recorded_and_skipped(silver):
    passed_sql, _, results = run_check(
        silver, [rule("R1", "no_such_column > 0", "quarantine"), rule("R2", "true", "drop"), rule("R3", "x > 0", "quarantine")],
        {"no_such_column": RuntimeError("UNRESOLVED_COLUMN no_such_column")})
    assert results["R1"][5] == "error" and "UNRESOLVED_COLUMN" in results["R1"][8]
    assert results["R2"][5] == "error" and "unknown action" in results["R2"][8]
    assert results["R3"][5] == "passed"
    assert "no_such_column" not in passed_sql and "x > 0" in passed_sql
