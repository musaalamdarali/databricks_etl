"""Multi-threaded marketplace simulator.

Four daemon threads, each with its own Postgres connection:
  1. clickstream  - shopper sessions -> Kafka topic ecommerce.clickstream
  2. sellers      - price changes, restocks, buy-box flips -> Postgres + ecommerce.seller_events
  3. orders       - order creation and lifecycle -> Postgres (captured by Debezium CDC)
  4. purger       - lag-safe physical cleanup of closed orders (DELETE + VACUUM FULL)

Usage:
  python simulator/simulator.py                 # full run (needs Aiven settings in .env)
  python simulator/simulator.py --no-kafka      # database side only, no Kafka needed
  python simulator/simulator.py --duration 120  # stop after 120 seconds
"""
import argparse
import itertools
import json
import logging
import queue
import random
import signal
import string
import threading
import time
import uuid
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from decimal import ROUND_HALF_UP, Decimal

from psycopg2 import errors
from psycopg2.extras import execute_values

import config
from seed_master_data import ensure_marketing_spend

log = logging.getLogger("simulator")
STOP = threading.Event()
IST = timezone(timedelta(hours=5, minutes=30))
CENT = Decimal("0.01")

_stats = Counter()
_stats_lock = threading.Lock()


def bump(name, n=1):
    with _stats_lock:
        _stats[name] += n


def money(value):
    return Decimal(value).quantize(CENT, rounding=ROUND_HALF_UP)


def weighted_choice(options):
    return random.choices(list(options), weights=list(options.values()), k=1)[0]


def traffic_intensity():
    """Share of peak traffic for the current hour in India: quiet at night, peak in the evening."""
    hour = datetime.now(IST).hour
    if 1 <= hour < 7:
        return 0.25
    if 7 <= hour < 11:
        return 0.55
    if 11 <= hour < 18:
        return 0.70
    if 18 <= hour < 23:
        return 1.00
    return 0.50


# ---------------------------------------------------------------------------
# Kafka output with a shared byte-rate limit
# ---------------------------------------------------------------------------
class RateLimiter:
    """Token bucket over bytes per second, shared by all producing threads."""

    def __init__(self, bytes_per_sec):
        self.rate = float(bytes_per_sec)
        self.capacity = self.rate * 2
        self.tokens = self.capacity
        self.stamp = time.monotonic()
        self.lock = threading.Lock()

    def acquire(self, n):
        while not STOP.is_set():
            with self.lock:
                now = time.monotonic()
                self.tokens = min(self.capacity, self.tokens + (now - self.stamp) * self.rate)
                self.stamp = now
                if self.tokens >= n:
                    self.tokens -= n
                    return True
                wait = (n - self.tokens) / self.rate
            STOP.wait(min(wait, 0.5))
        return False


class EventSink:
    """Sends JSON events to Kafka, or just counts them when Kafka is disabled."""

    def __init__(self, enabled):
        self.producer = None
        self.limiter = RateLimiter(config.MAX_KAFKA_BYTES_PER_SEC)
        if enabled:
            from confluent_kafka import Producer

            self.producer = Producer({**config.kafka_config(), "client.id": "ecom-simulator",
                                      "linger.ms": 200, "compression.type": "lz4"})

    def _on_delivery(self, err, _msg):
        if err is not None:
            bump("kafka_delivery_errors")

    def send(self, topic, key, payload):
        data = json.dumps(payload, default=str).encode("utf-8")
        bump(f"events:{topic}")
        if self.producer is None:
            return
        if not self.limiter.acquire(len(data)):
            return
        for _ in range(50):
            try:
                self.producer.produce(topic, key=str(key), value=data, on_delivery=self._on_delivery)
                break
            except BufferError:
                self.producer.poll(0.2)
        self.producer.poll(0)
        bump("kafka_bytes", len(data))

    def flush(self):
        if self.producer is not None:
            self.producer.flush(15)


# ---------------------------------------------------------------------------
# In-memory view of master data
# ---------------------------------------------------------------------------
class Catalog:
    """Offers, customers and promotions cached for fast random picks. Offers are refreshed periodically."""

    def __init__(self):
        self.customers = {}          # customer_id -> [(address_id, city, state, tier)]
        self.customer_ids = []
        self.promos = []             # (promo_id, discount_type, discount_value, min_order_value)
        self._offers = ([], [], {})  # (variant_ids, cumulative weights, variant_id -> [offer dict])

    def load_static(self, conn):
        with conn.cursor() as cur:
            cur.execute("SELECT customer_id, address_id, city, state, city_tier FROM customer_addresses")
            customers = defaultdict(list)
            for customer_id, address_id, city, state, tier in cur.fetchall():
                customers[customer_id].append((address_id, city, state, tier))
            cur.execute("SELECT promo_id, discount_type, discount_value, min_order_value FROM promotions WHERE is_active")
            self.promos = cur.fetchall()
        self.customers = dict(customers)
        self.customer_ids = list(customers)

    def refresh_offers(self, conn):
        with conn.cursor() as cur:
            cur.execute("""SELECT o.offer_id, o.seller_id, o.variant_id, o.offer_price, o.is_buy_box_winner,
                                  p.product_name, c.category_name
                           FROM seller_offers o
                           JOIN product_variants v ON v.variant_id = o.variant_id
                           JOIN products p ON p.product_id = v.product_id
                           JOIN categories c ON c.category_id = p.category_id
                           WHERE o.is_active""")
            by_variant = defaultdict(list)
            for offer_id, seller_id, variant_id, price, winner, name, category in cur.fetchall():
                by_variant[variant_id].append({"offer_id": offer_id, "seller_id": seller_id, "variant_id": variant_id,
                                               "price": price, "winner": winner, "name": name, "category": category})
        # Stable popularity ranking: the same few variants stay popular across refreshes.
        variant_ids = sorted(by_variant)
        random.Random(42).shuffle(variant_ids)
        weights = [1.0 / (rank ** config.PRODUCT_POPULARITY_SKEW) for rank in range(1, len(variant_ids) + 1)]
        self._offers = (variant_ids, list(itertools.accumulate(weights)), dict(by_variant))

    def pick_offer(self):
        variant_ids, cum_weights, by_variant = self._offers
        variant_id = random.choices(variant_ids, cum_weights=cum_weights, k=1)[0]
        offers = by_variant[variant_id]
        winners = [o for o in offers if o["winner"]]
        if winners and random.random() < config.BUY_BOX_CLICK_SHARE:
            return winners[0]
        return random.choice(offers)


# ---------------------------------------------------------------------------
# Transactions with retry
# ---------------------------------------------------------------------------
RETRYABLE = (errors.LockNotAvailable, errors.DeadlockDetected, errors.SerializationFailure)


def run_txn(conn, fn, *args):
    """Run fn(cursor, *args) in one transaction; retry on lock timeouts and deadlocks."""
    for attempt in range(3):
        try:
            with conn.cursor() as cur:
                result = fn(cur, *args)
            conn.commit()
            return result
        except RETRYABLE:
            conn.rollback()
            bump("txn_retries")
            time.sleep(0.3 * (attempt + 1))
        except Exception:
            conn.rollback()
            raise
    bump("txn_gave_up")
    return None


def guarded(name, fn, *args):
    """Keep a worker alive: log the error, wait, and start it again with a fresh connection."""
    while not STOP.is_set():
        try:
            fn(*args)
        except Exception:
            log.exception("worker %s crashed; restarting in 3s", name)
            bump(f"crashes:{name}")
            STOP.wait(3)


# ---------------------------------------------------------------------------
# Worker 1: clickstream and funnel
# ---------------------------------------------------------------------------
# ---------------------------------------------------------------------------
# Deliberately bad data: each defect breaks one data quality rule (rule id in databricks/sql/dq_rules.sql)
# ---------------------------------------------------------------------------
CLICK_DEFECTS = ["CE01", "CE02", "CE03", "CE04", "CE05", "CE06"]
ORDER_DEFECTS = ["OR01", "OR02", "OR03", "OR04", "OR05"]
ITEM_DEFECTS = ["OI01", "OI02", "OI03", "OI04"]


def pick_defect(defects):
    """One rule to break, for BAD_DATA_RATE of the records; otherwise None."""
    return random.choice(defects) if random.random() < config.BAD_DATA_RATE else None


def corrupt_click(event, defect):
    if defect == "CE06" and event.get("price") is None:
        defect = "CE03"                              # only item events carry a price
    if defect == "CE01":
        event["event_id"] = None
    elif defect == "CE02":
        event["event_ts"] = "not-a-timestamp"
    elif defect == "CE03":
        event["event_type"] = "page_ping"            # not one of the five known types
    elif defect == "CE04":
        event["session_id"] = None
    elif defect == "CE05":                           # device clock set ahead
        event["event_ts"] = (datetime.now(timezone.utc) + timedelta(hours=random.uniform(1, 3))).isoformat()
    elif defect == "CE06":
        event["price"] = -event["price"]
    bump(f"bad_click:{defect}")


def emit_click(sink, session, event_type, **extra):
    event_ts = datetime.now(timezone.utc)
    roll = random.random()
    if roll < config.VERY_LATE_EVENT_RATE:
        event_ts -= timedelta(minutes=random.uniform(*config.VERY_LATE_EVENT_MINUTES))
        bump("click_very_late")
    elif roll < config.VERY_LATE_EVENT_RATE + config.LATE_EVENT_RATE:
        event_ts -= timedelta(minutes=random.uniform(*config.LATE_EVENT_MINUTES))
        bump("click_late")
    event = {
        "event_id": str(uuid.uuid4()),
        "event_type": event_type,
        "session_id": session["session_id"],
        "customer_id": session["customer_id"],
        "utm_source": session["utm_source"],
        "device": session["device"],
        "city": session["city"],
        "event_ts": event_ts.isoformat(),
        **extra,
    }
    defect = pick_defect(CLICK_DEFECTS)
    if defect:
        corrupt_click(event, defect)
    sink.send(config.TOPIC_CLICKSTREAM, session["session_id"], event)
    if random.random() < config.DUPLICATE_EVENT_RATE:
        sink.send(config.TOPIC_CLICKSTREAM, session["session_id"], event)
        bump("click_duplicates")


def new_session(catalog):
    anonymous = random.random() < config.ANONYMOUS_SESSION_SHARE
    customer_id = None if anonymous else random.choice(catalog.customer_ids)
    if customer_id is not None:
        city = catalog.customers[customer_id][0][1]
    else:
        city = random.choices(config.CITIES, weights=[c[3] for c in config.CITIES], k=1)[0][0]
    return {
        "session_id": str(uuid.uuid4()),
        "customer_id": customer_id,
        "utm_source": weighted_choice({s: spec["weight"] for s, spec in config.UTM_SOURCES.items()}),
        "device": weighted_choice(config.DEVICES),
        "city": city,
        "state": "session_start",
        "cart": {},          # offer_id -> quantity
        "last_offer": None,
    }


def hand_off_cart(session, cart_queue, converted):
    if session["customer_id"] is None or not session["cart"]:
        return
    try:
        cart_queue.put_nowait({"session_id": session["session_id"], "customer_id": session["customer_id"],
                               "utm_source": session["utm_source"], "cart": dict(session["cart"]),
                               "converted": converted})
    except queue.Full:
        bump("carts_dropped_queue_full")


def step_session(sink, catalog, session, cart_queue):
    """Advance a session by one step. Returns True when the session has ended."""
    conv = config.UTM_SOURCES[session["utm_source"]]["conv"]
    options = dict(config.FUNNEL[session["state"]])
    for boosted in ("add_to_cart", "checkout_start"):
        if boosted in options:
            options[boosted] = min(options[boosted] * conv, 0.9)
    if session["customer_id"] is None:
        options.pop("checkout_start", None)          # anonymous shoppers cannot check out
    options["exit"] = max(0.0, 1.0 - sum(options.values()))
    nxt = weighted_choice(options)

    if nxt == "exit":
        hand_off_cart(session, cart_queue, converted=False)
        return True
    if nxt == "search":
        offer = catalog.pick_offer()
        emit_click(sink, session, "search", search_query=random.choice([offer["category"], offer["name"].split()[0]]).lower())
    elif nxt == "view_item":
        offer = catalog.pick_offer()
        session["last_offer"] = offer
        emit_click(sink, session, "view_item", offer_id=offer["offer_id"], variant_id=offer["variant_id"],
                   seller_id=offer["seller_id"], price=float(offer["price"]))
    elif nxt == "add_to_cart":
        offer = session["last_offer"]
        quantity = random.choices([1, 2, 3], weights=[0.78, 0.17, 0.05], k=1)[0]
        session["cart"][offer["offer_id"]] = quantity
        emit_click(sink, session, "add_to_cart", offer_id=offer["offer_id"], variant_id=offer["variant_id"],
                   seller_id=offer["seller_id"], price=float(offer["price"]), quantity=quantity)
    elif nxt == "checkout_start":
        emit_click(sink, session, "checkout_start", cart_items=len(session["cart"]))
        hand_off_cart(session, cart_queue, converted=True)
        bump("checkouts")
        return True
    session["state"] = nxt
    return False


def worker_clickstream(sink, catalog, cart_queue):
    conn = config.pg_connect("sim_clickstream", autocommit=True)
    try:
        sessions = {}
        last_refresh = last_spend = 0.0
        while not STOP.is_set():
            now = time.monotonic()
            if now - last_refresh > 60:
                catalog.refresh_offers(conn)     # pick up price changes and buy-box flips
                last_refresh = now
            if now - last_spend > 600:
                with conn.cursor() as cur:
                    ensure_marketing_spend(cur)  # adds today's ad spend after midnight
                last_spend = now

            if len(sessions) < config.MAX_ACTIVE_SESSIONS and random.random() < 0.5:
                session = new_session(catalog)
                sessions[session["session_id"]] = session
                emit_click(sink, session, "session_start")
                bump("sessions")
            if sessions:
                session = sessions[random.choice(list(sessions))]
                if step_session(sink, catalog, session, cart_queue):
                    del sessions[session["session_id"]]
            STOP.wait(config.CLICK_TICK_SECONDS / traffic_intensity())
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Worker 2: seller portal and buy-box
# ---------------------------------------------------------------------------
def seller_price_change(cur, direction):
    cur.execute("SELECT offer_id, variant_id FROM seller_offers WHERE is_active ORDER BY random() LIMIT 1")
    offer_id, variant_id = cur.fetchone()
    # Lock every competing offer for this variant so the buy-box flip is consistent.
    cur.execute("""SELECT offer_id, seller_id, offer_price, cost_price, is_buy_box_winner FROM seller_offers
                   WHERE variant_id = %s AND is_active ORDER BY offer_id FOR UPDATE""", (variant_id,))
    offers = {row[0]: {"seller_id": row[1], "price": row[2], "cost": row[3], "winner": row[4]} for row in cur.fetchall()}
    target = offers[offer_id]
    old_price = target["price"]
    if direction == "price_drop":
        new_price = money(old_price * Decimal(str(1 - random.uniform(*config.PRICE_DROP_RANGE))))
        new_price = max(new_price, money(target["cost"] * Decimal(str(config.MIN_MARGIN_OVER_COST))))
    else:
        new_price = money(old_price * Decimal(str(1 + random.uniform(*config.PRICE_INCREASE_RANGE))))
    if new_price == old_price:
        return []
    target["price"] = new_price
    cur.execute("UPDATE seller_offers SET offer_price = %s, updated_at = now() WHERE offer_id = %s", (new_price, offer_id))

    events = [{"event_type": direction, "seller_id": target["seller_id"], "offer_id": offer_id, "variant_id": variant_id,
               "old_price": float(old_price), "new_price": float(new_price)}]
    new_winner = min(offers, key=lambda oid: (offers[oid]["price"], oid))
    old_winner = next((oid for oid, o in offers.items() if o["winner"]), None)
    if new_winner != old_winner:
        if old_winner is not None:
            cur.execute("UPDATE seller_offers SET is_buy_box_winner = FALSE, updated_at = now() WHERE offer_id = %s", (old_winner,))
        cur.execute("UPDATE seller_offers SET is_buy_box_winner = TRUE, updated_at = now() WHERE offer_id = %s", (new_winner,))
        events.append({"event_type": "buy_box_won", "seller_id": offers[new_winner]["seller_id"], "offer_id": new_winner,
                       "variant_id": variant_id, "new_price": float(offers[new_winner]["price"]),
                       "previous_winner_offer_id": old_winner})
    return events


def seller_restock(cur):
    # Sellers restock whatever is running lowest.
    cur.execute("""SELECT inventory_id, offer_id, seller_id, variant_id FROM inventory
                   ORDER BY stock_on_hand + (random() * 30)::int LIMIT 1""")
    inventory_id, offer_id, seller_id, variant_id = cur.fetchone()
    units = random.randint(*config.RESTOCK_UNITS)
    cur.execute("""UPDATE inventory SET stock_on_hand = stock_on_hand + %s, updated_at = now()
                   WHERE inventory_id = %s RETURNING stock_on_hand""", (units, inventory_id))
    return [{"event_type": "restock", "seller_id": seller_id, "offer_id": offer_id, "variant_id": variant_id,
             "quantity": units, "stock_on_hand": cur.fetchone()[0]}]


def worker_sellers(sink):
    conn = config.pg_connect("sim_sellers", lock_timeout_ms=15000)
    try:
        while not STOP.is_set():
            action = weighted_choice(config.SELLER_ACTIONS)
            if action == "restock":
                events = run_txn(conn, seller_restock)
            else:
                events = run_txn(conn, seller_price_change, action)
            # Postgres is the source of truth: publish telemetry only after the commit.
            for event in events or []:
                event.update(event_id=str(uuid.uuid4()), event_ts=datetime.now(timezone.utc).isoformat())
                sink.send(config.TOPIC_SELLER_EVENTS, event["seller_id"], event)
                bump(f"seller:{event['event_type']}")
            STOP.wait(random.uniform(*config.SELLER_TICK_SECONDS))
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Worker 3: order-to-payout lifecycle
# ---------------------------------------------------------------------------
def insert_cart(cur, customer_id, cart, status):
    cur.execute("INSERT INTO carts (customer_id, cart_status) VALUES (%s, %s) RETURNING cart_id", (customer_id, status))
    cart_id = cur.fetchone()[0]
    execute_values(cur, "INSERT INTO cart_items (cart_id, offer_id, quantity) VALUES %s",
                   [(cart_id, offer_id, quantity) for offer_id, quantity in cart.items()])


def create_order(cur, catalog, item):
    """Turn a checked-out cart into an order. Returns the outcome label."""
    customer_id, cart = item["customer_id"], item["cart"]
    if not item["converted"]:
        insert_cart(cur, customer_id, cart, "ABANDONED")
        return "cart_abandoned"

    # Lock the inventory rows (in a fixed order) and read current prices.
    cur.execute("""SELECT o.offer_id, o.seller_id, o.variant_id, o.offer_price, s.commission_rate, i.stock_on_hand
                   FROM inventory i
                   JOIN seller_offers o ON o.offer_id = i.offer_id
                   JOIN sellers s ON s.seller_id = o.seller_id
                   WHERE i.offer_id = ANY(%s) AND o.is_active
                   ORDER BY i.inventory_id FOR UPDATE OF i""", (list(cart),))
    lines = []
    for offer_id, seller_id, variant_id, price, commission_rate, stock in cur.fetchall():
        quantity = min(cart[offer_id], stock)
        if quantity > 0:
            commission = money(price * quantity * commission_rate / 100)
            lines.append((offer_id, seller_id, variant_id, quantity, price, commission))
    if not lines:
        insert_cart(cur, customer_id, cart, "ABANDONED")   # everything went out of stock
        return "cart_out_of_stock"
    insert_cart(cur, customer_id, cart, "CONVERTED")

    gross = sum(price * quantity for _, _, _, quantity, price, _ in lines)
    promo_id, discount = None, Decimal("0.00")
    if catalog.promos and random.random() < config.PROMO_USE_RATE:
        pid, kind, value, min_value = random.choice(catalog.promos)
        if gross >= min_value:
            promo_id = pid
            discount = gross * value / 100 if kind == "PERCENT" else min(value, gross / 2)
            discount = money(min(discount, gross * Decimal("0.30")))
    address_id, city, state, _tier = random.choice(catalog.customers[customer_id])

    # A defective order or item is written wrong and corrected straight after, in the same
    # transaction: CDC carries both versions (bad, then good) and Postgres ends up correct.
    good = {"customer_id": customer_id, "order_status": "CREATED", "gross_amount": money(gross),
            "discount_amount": discount, "net_amount": money(gross - discount), "closed_at": None}
    written = dict(good)
    defect = pick_defect(ORDER_DEFECTS)
    if defect == "OR01":
        written["customer_id"] = None
    elif defect == "OR02":
        written["order_status"] = "UNKNOWN"
    elif defect == "OR03":
        written["gross_amount"] = -good["gross_amount"]
        written["net_amount"] = written["gross_amount"] - discount
    elif defect == "OR04":
        written["net_amount"] = good["net_amount"] + Decimal("10.00")
    elif defect == "OR05":
        written["closed_at"] = datetime.now(timezone.utc) - timedelta(hours=1)
    cur.execute("""INSERT INTO orders (customer_id, address_id, promo_id, session_id, utm_source, order_status,
                                       gross_amount, discount_amount, net_amount, shipping_city, shipping_state,
                                       closed_at, gift_wrap)
                   VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s) RETURNING order_id""",
                (written["customer_id"], address_id, promo_id, item["session_id"], item["utm_source"],
                 written["order_status"], written["gross_amount"], discount, written["net_amount"], city, state,
                 written["closed_at"], random.random() < config.GIFT_WRAP_RATE))
    order_id = cur.fetchone()[0]
    if defect:
        cur.execute("""UPDATE orders SET customer_id = %s, order_status = %s, gross_amount = %s, net_amount = %s,
                              closed_at = %s WHERE order_id = %s""",
                    (good["customer_id"], good["order_status"], good["gross_amount"], good["net_amount"],
                     good["closed_at"], order_id))
        bump(f"bad_order:{defect}")

    rows, fixes = [], {}
    for position, (offer_id, seller_id, variant_id, quantity, price, commission) in enumerate(lines):
        row = [order_id, offer_id, seller_id, variant_id, quantity, price, commission, "PENDING_PACK"]
        defect = pick_defect(ITEM_DEFECTS)
        if defect == "OI01":
            row[0] = None
        elif defect == "OI02":
            row[4] = 0
        elif defect == "OI03":
            row[5] = -price
        elif defect == "OI04":
            row[6] = price * quantity + commission       # fee larger than the line is worth
        if defect:
            fixes[position] = (order_id, quantity, price, commission)
            bump(f"bad_order_item:{defect}")
        rows.append(tuple(row))
    item_ids = execute_values(cur, """INSERT INTO order_items (order_id, offer_id, seller_id, variant_id, quantity,
                                                               unit_price, commission_fee, item_status)
                                      VALUES %s RETURNING order_item_id""", rows, fetch=True)
    for position, values in fixes.items():
        cur.execute("""UPDATE order_items SET order_id = %s, quantity = %s, unit_price = %s, commission_fee = %s
                       WHERE order_item_id = %s""", (*values, item_ids[position][0]))
    for offer_id, _, _, quantity, _, _ in lines:
        cur.execute("UPDATE inventory SET stock_on_hand = stock_on_hand - %s, updated_at = now() WHERE offer_id = %s",
                    (quantity, offer_id))

    method = weighted_choice(config.PAYMENT_METHODS)
    if method == "COD":
        status = "INITIATED"                         # collected at the doorstep
    else:
        status = "FAILED" if random.random() < config.PAYMENT_FAILURE_RATE else "SUCCESS"
    cur.execute("""INSERT INTO payments (order_id, payment_method, payment_status, gateway_name, paid_at)
                   VALUES (%s, %s, %s, %s, CASE WHEN %s = 'SUCCESS' THEN now() END)""",
                (order_id, method, status, random.choice(config.PAYMENT_GATEWAYS[method]), status))
    return "order_created"


def restock_items(cur, items):
    for item in sorted(items, key=lambda i: i["offer_id"]):
        cur.execute("UPDATE inventory SET stock_on_hand = stock_on_hand + %s, updated_at = now() WHERE offer_id = %s",
                    (item["quantity"], item["offer_id"]))


def set_item_status(cur, item, status):
    cur.execute("UPDATE order_items SET item_status = %s, updated_at = now() WHERE order_item_id = %s",
                (status, item["order_item_id"]))
    item["status"] = status


def set_order(cur, order_id, status=None, close=False):
    cur.execute("""UPDATE orders SET order_status = COALESCE(%s, order_status), updated_at = now(),
                          closed_at = CASE WHEN %s THEN now() ELSE closed_at END
                   WHERE order_id = %s""", (status, close, order_id))


def post_sale_events(cur, order, items, prepaid_key):
    """Rolled once, at the moment the whole order is delivered: returns, reviews and support tickets."""
    for item in items:
        breached = item["sla_breached"]
        return_rate = config.RETURN_RATE[prepaid_key] + (config.RETURN_RATE_BREACH_UPLIFT if breached else 0)
        if random.random() < return_rate:
            set_item_status(cur, item, "RETURN_REQUESTED")
            cur.execute("""INSERT INTO returns_refunds (order_item_id, return_reason, refund_amount, refund_status)
                           VALUES (%s, %s, %s, 'REQUESTED')""",
                        (item["order_item_id"], random.choice(config.RETURN_REASONS), item["unit_price"] * item["quantity"]))
            cur.execute("UPDATE seller_payouts SET payout_status = 'HELD' WHERE order_item_id = %s", (item["order_item_id"],))
            bump("returns_requested")
        if random.random() < config.REVIEW_RATE:
            weights = config.RATING_WEIGHTS_BREACHED if breached else config.RATING_WEIGHTS_NORMAL
            rating = random.choices([1, 2, 3, 4, 5], weights=weights, k=1)[0]
            cur.execute("""INSERT INTO product_reviews (order_item_id, customer_id, variant_id, seller_id, rating, review_text)
                           VALUES (%s, %s, %s, %s, %s, %s)""",
                        (item["order_item_id"], order["customer_id"], item["variant_id"], item["seller_id"], rating,
                         random.choice(config.REVIEW_TEXTS[rating])))
            bump("reviews")
        if random.random() < config.TICKET_RATE["BREACHED" if breached else "NORMAL"]:
            category = "Delivery delay" if breached and random.random() < 0.6 else random.choice(config.ISSUE_CATEGORIES)
            cur.execute("""INSERT INTO support_tickets (order_item_id, customer_id, seller_id, issue_category, ticket_status)
                           VALUES (%s, %s, %s, %s, 'OPEN')""",
                        (item["order_item_id"], order["customer_id"], item["seller_id"], category))
            bump("tickets")


def advance_in_fulfilment(cur, order, items, payment):
    """CONFIRMED / PARTIALLY_SHIPPED: pack, ship and deliver item by item."""
    changed = False
    for item in items:
        if item["status"] == "PENDING_PACK" and random.random() < config.PACK_PROB:
            set_item_status(cur, item, "PACKED")
            changed = True
        elif item["status"] == "PACKED" and random.random() < config.SHIP_PROB:
            set_item_status(cur, item, "SHIPPED")
            awb = "".join(random.choices(string.digits, k=12))
            cur.execute("""INSERT INTO shipments (order_item_id, seller_id, courier_partner, awb_number)
                           VALUES (%s, %s, %s, %s)""",
                        (item["order_item_id"], item["seller_id"], weighted_choice(config.COURIERS), awb))
            changed = True
        elif item["status"] == "SHIPPED" and random.random() < config.DELIVER_PROB:
            set_item_status(cur, item, "DELIVERED")
            item["sla_breached"] = random.random() < config.SLA_BREACH_RATE[order["city_tier"]]
            cur.execute("UPDATE shipments SET delivered_at = now(), sla_breached = %s WHERE order_item_id = %s",
                        (item["sla_breached"], item["order_item_id"]))
            cur.execute("""INSERT INTO seller_payouts (seller_id, order_item_id, net_payout_amount, payout_status)
                           VALUES (%s, %s, %s, 'PENDING')""",
                        (item["seller_id"], item["order_item_id"],
                         item["unit_price"] * item["quantity"] - item["commission_fee"]))
            changed = True
    if not changed:
        return
    statuses = {item["status"] for item in items}
    if statuses == {"DELIVERED"}:
        if payment["method"] == "COD":
            cur.execute("UPDATE payments SET payment_status = 'SUCCESS', paid_at = now() WHERE payment_id = %s",
                        (payment["payment_id"],))
        post_sale_events(cur, order, items, "COD" if payment["method"] == "COD" else "PREPAID")
        set_order(cur, order["order_id"], "DELIVERED")
        bump("orders_delivered")
    elif statuses & {"SHIPPED", "DELIVERED"}:
        set_order(cur, order["order_id"], "PARTIALLY_SHIPPED")
    else:
        set_order(cur, order["order_id"])


def advance_post_sale(cur, order, items, payment):
    """DELIVERED: resolve returns, tickets and payouts; close the order when nothing is left."""
    order_id = order["order_id"]
    pending = False
    by_id = {item["order_item_id"]: item for item in items}

    cur.execute("""SELECT r.return_id, r.order_item_id FROM returns_refunds r
                   JOIN order_items i ON i.order_item_id = r.order_item_id
                   WHERE i.order_id = %s AND r.refund_status = 'REQUESTED'""", (order_id,))
    for return_id, order_item_id in cur.fetchall():
        if random.random() < config.POST_SALE_RESOLVE_PROB:
            cur.execute("UPDATE returns_refunds SET refund_status = 'REFUNDED' WHERE return_id = %s", (return_id,))
            set_item_status(cur, by_id[order_item_id], "RETURNED")
            restock_items(cur, [by_id[order_item_id]])
            bump("returns_completed")
        else:
            pending = True

    cur.execute("""SELECT t.ticket_id FROM support_tickets t JOIN order_items i ON i.order_item_id = t.order_item_id
                   WHERE i.order_id = %s AND t.ticket_status = 'OPEN'""", (order_id,))
    for (ticket_id,) in cur.fetchall():
        if random.random() < config.POST_SALE_RESOLVE_PROB:
            cur.execute("UPDATE support_tickets SET ticket_status = 'RESOLVED', resolution_time_mins = %s WHERE ticket_id = %s",
                        (int(random.lognormvariate(5.0, 1.0)) + 5, ticket_id))
        else:
            pending = True

    cur.execute("""SELECT p.payout_id FROM seller_payouts p JOIN order_items i ON i.order_item_id = p.order_item_id
                   WHERE i.order_id = %s AND p.payout_status = 'PENDING'""", (order_id,))
    for (payout_id,) in cur.fetchall():
        if random.random() < config.POST_SALE_RESOLVE_PROB:
            cur.execute("UPDATE seller_payouts SET payout_status = 'PROCESSED', settled_at = now() WHERE payout_id = %s",
                        (payout_id,))
        else:
            pending = True

    if not pending:
        if all(item["status"] == "RETURNED" for item in items):
            cur.execute("UPDATE payments SET payment_status = 'REFUNDED' WHERE payment_id = %s", (payment["payment_id"],))
        set_order(cur, order_id, close=True)
        bump("orders_closed")
    else:
        set_order(cur, order_id)


def advance_orders(cur):
    """Move a batch of open orders one step along their lifecycle."""
    cur.execute("""SELECT o.order_id, o.order_status, o.customer_id, a.city_tier
                   FROM orders o JOIN customer_addresses a ON a.address_id = o.address_id
                   WHERE o.closed_at IS NULL AND o.updated_at < now() - make_interval(secs => %s)
                   ORDER BY o.updated_at LIMIT %s FOR UPDATE OF o SKIP LOCKED""",
                (config.ORDER_STAGE_DELAY_SECONDS, config.ORDERS_ADVANCED_PER_TICK))
    orders = [{"order_id": r[0], "status": r[1], "customer_id": r[2], "city_tier": r[3]} for r in cur.fetchall()]
    for order in orders:
        cur.execute("SELECT payment_id, payment_method, payment_status FROM payments WHERE order_id = %s", (order["order_id"],))
        payment = dict(zip(("payment_id", "method", "status"), cur.fetchone()))
        cur.execute("""SELECT i.order_item_id, i.offer_id, i.seller_id, i.variant_id, i.quantity, i.unit_price,
                              i.commission_fee, i.item_status, COALESCE(s.sla_breached, FALSE)
                       FROM order_items i LEFT JOIN shipments s ON s.order_item_id = i.order_item_id
                       WHERE i.order_id = %s ORDER BY i.order_item_id""", (order["order_id"],))
        items = [dict(zip(("order_item_id", "offer_id", "seller_id", "variant_id", "quantity", "unit_price",
                           "commission_fee", "status", "sla_breached"), row)) for row in cur.fetchall()]

        if order["status"] == "CREATED":
            cancel_rate = config.CANCEL_RATE["COD" if payment["method"] == "COD" else "PREPAID"]
            if payment["status"] == "FAILED" or random.random() < cancel_rate:
                if payment["status"] == "SUCCESS":
                    cur.execute("UPDATE payments SET payment_status = 'REFUNDED' WHERE payment_id = %s", (payment["payment_id"],))
                elif payment["status"] == "INITIATED":
                    cur.execute("UPDATE payments SET payment_status = 'FAILED' WHERE payment_id = %s", (payment["payment_id"],))
                restock_items(cur, items)
                set_order(cur, order["order_id"], "CANCELLED", close=True)   # business cancel = UPDATE, never DELETE
                bump("orders_cancelled")
            else:
                set_order(cur, order["order_id"], "CONFIRMED")
        elif order["status"] in ("CONFIRMED", "PARTIALLY_SHIPPED"):
            advance_in_fulfilment(cur, order, items, payment)
        elif order["status"] == "DELIVERED":
            advance_post_sale(cur, order, items, payment)
    return len(orders)


def address_event(cur, catalog):
    """A customer edits their address book. Returns the outcome label, or None if nothing was done."""
    action = weighted_choice(config.ADDRESS_ACTIONS)
    customer_id = random.choice(catalog.customer_ids)
    addresses = catalog.customers[customer_id]
    city, state, tier, _ = random.choices(config.CITIES, weights=[c[3] for c in config.CITIES], k=1)[0]
    pincode = str(random.randint(110001, 855999))
    if action == "address_moved":
        address_id = random.choice(addresses)[0]
        cur.execute("UPDATE customer_addresses SET city = %s, state = %s, city_tier = %s, pincode = %s WHERE address_id = %s",
                    (city, state, tier, pincode, address_id))
        catalog.customers[customer_id] = [(address_id, city, state, tier) if a[0] == address_id else a for a in addresses]
    elif action == "address_added":
        if len(addresses) >= 3:
            return None
        cur.execute("""INSERT INTO customer_addresses (customer_id, address_type, city, state, city_tier, pincode)
                       VALUES (%s, 'OTHER', %s, %s, %s, %s) RETURNING address_id""", (customer_id, city, state, tier, pincode))
        catalog.customers[customer_id] = addresses + [(cur.fetchone()[0], city, state, tier)]
    else:
        if len(addresses) < 2:
            return None                              # every customer keeps at least one address
        address_id = addresses[-1][0]
        cur.execute("""DELETE FROM customer_addresses a WHERE a.address_id = %s
                       AND NOT EXISTS (SELECT 1 FROM orders o WHERE o.address_id = a.address_id)""", (address_id,))
        if cur.rowcount == 0:
            return None                              # an order still ships to it
        catalog.customers[customer_id] = addresses[:-1]
    return action


def worker_orders(catalog, cart_queue):
    conn = config.pg_connect("sim_orders", lock_timeout_ms=15000)
    try:
        while not STOP.is_set():
            if random.random() < config.ADDRESS_EVENT_RATE:
                outcome = run_txn(conn, address_event, catalog)
                if outcome:
                    bump(outcome)
            for _ in range(10):                      # drain a few waiting carts per tick
                try:
                    item = cart_queue.get_nowait()
                except queue.Empty:
                    break
                outcome = run_txn(conn, create_order, catalog, item)
                if outcome:
                    bump(outcome)
            run_txn(conn, advance_orders)
            STOP.wait(config.ORDER_TICK_SECONDS)
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Worker 4: lag-safe purger
# ---------------------------------------------------------------------------
ORDER_CHILD_TABLES = ["seller_payouts", "shipments", "returns_refunds", "product_reviews", "support_tickets"]
PURGED_TABLES = ORDER_CHILD_TABLES + ["payments", "order_items", "orders", "cart_items", "carts"]


def slot_allows_purge(cur):
    """True only if the Debezium slot exists, is healthy and has (almost) caught up."""
    if not config.PURGE_REQUIRE_SLOT:
        log.warning("purger: PURGE_REQUIRE_SLOT=false - skipping the replication check (purged rows may be lost to CDC)")
        return True
    cur.execute("""SELECT wal_status, pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)
                   FROM pg_replication_slots WHERE slot_name = %s""", (config.REPLICATION_SLOT,))
    rows = cur.fetchall()
    if len(rows) != 1:
        log.warning("purger: replication slot '%s' not found - is Debezium running? Skipping purge.", config.REPLICATION_SLOT)
        return False
    wal_status, lag = rows[0]
    if wal_status in ("lost", "unreserved"):
        log.warning("purger: slot wal_status=%s (slot invalid or about to be) - skipping purge.", wal_status)
        return False
    if lag is None:
        log.warning("purger: replication lag unknown - skipping purge.")
        return False
    if lag >= config.PURGE_MAX_LAG_BYTES:
        log.warning("purger: Debezium is %.1f MB behind (limit 5 MB) - skipping purge.", float(lag) / 1048576)
        return False
    return True


def tables_size(cur):
    cur.execute("SELECT COALESCE(sum(pg_total_relation_size(t::regclass)), 0) FROM unnest(%s::text[]) t", (PURGED_TABLES,))
    return int(cur.fetchone()[0])


def purge_once(conn):
    """One purge cycle on an autocommit connection. Returns the number of orders deleted."""
    age = timedelta(minutes=config.PURGE_MIN_AGE_MINUTES)
    with conn.cursor() as cur:
        if not slot_allows_purge(cur):
            bump("purge_skipped")
            return 0
        size_before = tables_size(cur)

        cur.execute("BEGIN")
        try:
            cur.execute("SELECT order_id FROM orders WHERE closed_at < now() - %s ORDER BY order_id LIMIT %s",
                        (age, config.PURGE_BATCH_ORDERS))
            order_ids = [r[0] for r in cur.fetchall()]
            if order_ids:
                cur.execute("SELECT order_item_id FROM order_items WHERE order_id = ANY(%s)", (order_ids,))
                item_ids = [r[0] for r in cur.fetchall()]
                for table in ORDER_CHILD_TABLES:
                    cur.execute(f"DELETE FROM {table} WHERE order_item_id = ANY(%s)", (item_ids,))
                cur.execute("DELETE FROM payments WHERE order_id = ANY(%s)", (order_ids,))
                cur.execute("DELETE FROM order_items WHERE order_id = ANY(%s)", (order_ids,))
                cur.execute("DELETE FROM orders WHERE order_id = ANY(%s)", (order_ids,))
            # Finished carts are never touched again either.
            cur.execute("""SELECT cart_id FROM carts WHERE cart_status IN ('CONVERTED', 'ABANDONED')
                           AND updated_at < now() - %s LIMIT %s""", (age, config.PURGE_BATCH_ORDERS * 4))
            cart_ids = [r[0] for r in cur.fetchall()]
            if cart_ids:
                cur.execute("DELETE FROM cart_items WHERE cart_id = ANY(%s)", (cart_ids,))
                cur.execute("DELETE FROM carts WHERE cart_id = ANY(%s)", (cart_ids,))
            cur.execute("COMMIT")
        except Exception:
            cur.execute("ROLLBACK")
            raise

        if not order_ids and not cart_ids:
            log.info("purger: nothing old enough to purge.")
            return 0
        for table in PURGED_TABLES:
            cur.execute(f"VACUUM FULL {table}")      # rewrites the table so the OS gets the space back
        size_after = tables_size(cur)
        bump("purged_orders", len(order_ids))
        bump("purged_carts", len(cart_ids))
        log.info("purger: deleted %d orders and %d carts; disk %0.1f MB -> %0.1f MB",
                 len(order_ids), len(cart_ids), size_before / 1048576, size_after / 1048576)
        return len(order_ids)


def worker_purger():
    if not config.PURGE_ENABLED:
        log.info("purger: disabled (PURGE_ENABLED=false)")
        STOP.wait()
        return
    conn = config.pg_connect("sim_purger", autocommit=True)   # VACUUM FULL cannot run inside a transaction
    try:
        while not STOP.wait(config.PURGE_INTERVAL_SECONDS):
            purge_once(conn)
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def main():
    parser = argparse.ArgumentParser(description="Marketplace simulator")
    parser.add_argument("--no-kafka", action="store_true", help="run the database side only; events are counted, not sent")
    parser.add_argument("--duration", type=float, default=0, help="stop after this many seconds (0 = run until Ctrl+C)")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", datefmt="%H:%M:%S")

    catalog = Catalog()
    conn = config.pg_connect("sim_main", autocommit=True)
    try:
        catalog.load_static(conn)
        catalog.refresh_offers(conn)
    finally:
        conn.close()
    if not catalog.customer_ids:
        raise SystemExit("No master data found. Run: python simulator/seed_master_data.py")

    sink = EventSink(enabled=not args.no_kafka)
    cart_queue = queue.Queue(maxsize=2000)
    signal.signal(signal.SIGINT, lambda *_: STOP.set())
    signal.signal(signal.SIGTERM, lambda *_: STOP.set())

    workers = [
        ("clickstream", worker_clickstream, (sink, catalog, cart_queue)),
        ("sellers", worker_sellers, (sink,)),
        ("orders", worker_orders, (catalog, cart_queue)),
        ("purger", worker_purger, ()),
    ]
    threads = [threading.Thread(target=guarded, args=(name, fn, *fn_args), name=name, daemon=True)
               for name, fn, fn_args in workers]
    for thread in threads:
        thread.start()
    log.info("simulator started (kafka=%s, purge=%s, traffic intensity now=%.2f)",
             "off" if args.no_kafka else "on", "on" if config.PURGE_ENABLED else "off", traffic_intensity())

    started = time.monotonic()
    try:
        while True:
            remaining = args.duration - (time.monotonic() - started) if args.duration else 30
            if remaining <= 0 or STOP.wait(min(30, remaining)):
                break
            with _stats_lock:
                snapshot = dict(sorted(_stats.items()))
            log.info("stats: %s", snapshot)
    finally:
        STOP.set()
        for thread in threads:
            thread.join(timeout=20)
        sink.flush()
        with _stats_lock:
            log.info("final stats: %s", dict(sorted(_stats.items())))


if __name__ == "__main__":
    main()
