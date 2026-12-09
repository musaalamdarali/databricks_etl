"""Simulator logic that needs neither Postgres nor Kafka."""
import random
from decimal import Decimal

import config
import pytest
import simulator


def click(**extra):
    return {"event_id": "e1", "event_type": "view_item", "session_id": "s1", "customer_id": 7,
            "event_ts": "2026-01-01T10:00:00+00:00", **extra}


@pytest.mark.parametrize("defect, broken", [
    ("CE01", lambda e: e["event_id"] is None),
    ("CE02", lambda e: e["event_ts"] == "not-a-timestamp"),
    ("CE03", lambda e: e["event_type"] not in ("session_start", "search", "view_item", "add_to_cart", "checkout_start")),
    ("CE04", lambda e: e["session_id"] is None),
    ("CE05", lambda e: e["event_ts"] > "2026-01-02"),
    ("CE06", lambda e: e["price"] < 0),
])
def test_each_click_defect_breaks_its_rule(defect, broken):
    event = click(price=499.0)
    simulator.corrupt_click(event, defect)
    assert broken(event)


def test_price_defect_on_event_without_price_becomes_unknown_type():
    event = click()
    simulator.corrupt_click(event, "CE06")
    assert event["event_type"] == "page_ping" and "price" not in event


def test_bad_data_rate_controls_how_often_a_defect_is_picked(monkeypatch):
    monkeypatch.setattr(config, "BAD_DATA_RATE", 0.0)
    assert all(simulator.pick_defect(simulator.CLICK_DEFECTS) is None for _ in range(200))
    monkeypatch.setattr(config, "BAD_DATA_RATE", 1.0)
    assert all(simulator.pick_defect(simulator.ORDER_DEFECTS) in simulator.ORDER_DEFECTS for _ in range(200))
    monkeypatch.setattr(config, "BAD_DATA_RATE", 0.05)
    random.seed(7)
    share = sum(simulator.pick_defect(simulator.ITEM_DEFECTS) is not None for _ in range(20000)) / 20000
    assert 0.04 < share < 0.06


def test_money_rounds_half_up_to_paise():
    assert simulator.money("10.005") == Decimal("10.01")
    assert simulator.money(Decimal("99.994")) == Decimal("99.99")


def test_address_actions_and_rates_are_valid():
    assert abs(sum(config.ADDRESS_ACTIONS.values()) - 1.0) < 1e-9
    assert 0 <= config.BAD_DATA_RATE <= 1 and 0 <= config.ADDRESS_EVENT_RATE <= 1
