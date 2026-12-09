"""Environment loading and simulation settings.

Every rate, weight and delay that shapes the simulated behaviour lives here,
so the simulation can be tuned without touching simulator.py.
"""
import os
from pathlib import Path

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parent.parent
load_dotenv(ROOT / ".env")


def _env(name, default=None):
    value = os.getenv(name)
    return default if value is None or value == "" else value


def _env_bool(name, default):
    return str(_env(name, default)).strip().lower() in ("1", "true", "yes", "on")


# --------------------------------------------------------------------------
# PostgreSQL
# --------------------------------------------------------------------------
PG_DSN = {
    "host": _env("POSTGRES_HOST", "localhost"),
    "port": int(_env("POSTGRES_PORT", "5433")),
    "dbname": _env("POSTGRES_DB", "ecommerce"),
    "user": _env("POSTGRES_USER", "ecom_user"),
    "password": _env("POSTGRES_PASSWORD", "ecom_password"),
}
REPLICATION_SLOT = "debezium"  # must match debezium.source.slot.name


def pg_connect(app_name, autocommit=False, lock_timeout_ms=None):
    import psycopg2

    options = f"-c lock_timeout={lock_timeout_ms}" if lock_timeout_ms else None
    conn = psycopg2.connect(application_name=app_name, options=options, **PG_DSN)
    conn.autocommit = autocommit
    return conn


# --------------------------------------------------------------------------
# Kafka (Aiven)
# --------------------------------------------------------------------------
TOPIC_CLICKSTREAM = "ecommerce.clickstream"
TOPIC_SELLER_EVENTS = "ecommerce.seller_events"
TOPIC_CDC = "ecom_cdc.all"
TOPIC_HEARTBEAT = "__debezium-heartbeat.ecom_cdc"
ALL_TOPICS = [TOPIC_CLICKSTREAM, TOPIC_SELLER_EVENTS, TOPIC_CDC, TOPIC_HEARTBEAT]
TOPIC_PARTITIONS = 2
TOPIC_REPLICATION_FACTOR = int(_env("KAFKA_TOPIC_REPLICATION_FACTOR", "-1"))


def kafka_config():
    """librdkafka settings shared by the producer and the topic admin client."""
    ca_path = Path(_env("AIVEN_CA_CERT_PATH", "./certs/ca.pem"))
    if not ca_path.is_absolute():
        ca_path = ROOT / ca_path
    bootstrap = _env("AIVEN_BOOTSTRAP_SERVERS")
    password = _env("AIVEN_SASL_PASSWORD")
    if not bootstrap or "<" in bootstrap or not password or "<" in password:
        raise SystemExit("Aiven Kafka settings are missing: fill AIVEN_* in .env (or run with --no-kafka).")
    if not ca_path.exists():
        raise SystemExit(f"Aiven CA certificate not found at {ca_path}. Download ca.pem from the Aiven console.")
    return {
        "bootstrap.servers": bootstrap,
        "security.protocol": _env("AIVEN_SECURITY_PROTOCOL", "SASL_SSL"),
        "sasl.mechanism": _env("AIVEN_SASL_MECHANISM", "SCRAM-SHA-256"),
        "sasl.username": _env("AIVEN_SASL_USERNAME", "avnadmin"),
        "sasl.password": password,
        "ssl.ca.location": str(ca_path),
    }


# Total simulator output to Kafka, kept under the Aiven free-tier throughput cap.
MAX_KAFKA_BYTES_PER_SEC = int(float(_env("SIM_MAX_KAFKA_KB_PER_SEC", "80")) * 1024)

# --------------------------------------------------------------------------
# Purger (Worker 4)
# --------------------------------------------------------------------------
PURGE_ENABLED = _env_bool("PURGE_ENABLED", "true")
PURGE_MIN_AGE_MINUTES = float(_env("PURGE_MIN_AGE_MINUTES", "5"))
PURGE_INTERVAL_SECONDS = float(_env("PURGE_INTERVAL_SECONDS", "300"))
PURGE_REQUIRE_SLOT = _env_bool("PURGE_REQUIRE_SLOT", "true")
PURGE_MAX_LAG_BYTES = 5 * 1024 * 1024
PURGE_BATCH_ORDERS = 5000

# --------------------------------------------------------------------------
# Reference data (Indian market)
# --------------------------------------------------------------------------
# (city, state, tier, relative share of customers)
CITIES = [
    ("Mumbai", "Maharashtra", "TIER_1", 14), ("Delhi", "Delhi", "TIER_1", 14),
    ("Bengaluru", "Karnataka", "TIER_1", 12), ("Hyderabad", "Telangana", "TIER_1", 8),
    ("Chennai", "Tamil Nadu", "TIER_1", 7), ("Kolkata", "West Bengal", "TIER_1", 6),
    ("Pune", "Maharashtra", "TIER_1", 6), ("Ahmedabad", "Gujarat", "TIER_1", 5),
    ("Jaipur", "Rajasthan", "TIER_2", 4), ("Surat", "Gujarat", "TIER_2", 4),
    ("Lucknow", "Uttar Pradesh", "TIER_2", 3), ("Indore", "Madhya Pradesh", "TIER_2", 3),
    ("Nagpur", "Maharashtra", "TIER_2", 2), ("Coimbatore", "Tamil Nadu", "TIER_2", 2),
    ("Kochi", "Kerala", "TIER_2", 2), ("Chandigarh", "Chandigarh", "TIER_2", 2),
    ("Vadodara", "Gujarat", "TIER_2", 2), ("Patna", "Bihar", "TIER_3", 1),
    ("Guwahati", "Assam", "TIER_3", 1), ("Ranchi", "Jharkhand", "TIER_3", 1),
    ("Jodhpur", "Rajasthan", "TIER_3", 1), ("Mysuru", "Karnataka", "TIER_3", 1),
    ("Nashik", "Maharashtra", "TIER_3", 1), ("Udaipur", "Rajasthan", "TIER_3", 1),
]

# (city, state, GST state code) - seller warehouse hubs
SELLER_HUBS = [
    ("Ahmedabad", "Gujarat", "24"), ("Bengaluru", "Karnataka", "29"), ("Mumbai", "Maharashtra", "27"),
    ("Delhi", "Delhi", "07"), ("Surat", "Gujarat", "24"), ("Jaipur", "Rajasthan", "08"),
]

# seller tier -> (share of sellers, commission % range)
SELLER_TIERS = {
    "PLATINUM": (0.10, (8.0, 10.0)), "GOLD": (0.25, (10.0, 13.0)),
    "SILVER": (0.40, (12.0, 16.0)), "BRONZE": (0.25, (15.0, 20.0)),
}

# utm_source -> traffic share, conversion multiplier, daily ad spend in INR
UTM_SOURCES = {
    "google": {"weight": 0.30, "conv": 1.15, "daily_spend": 45000},
    "instagram": {"weight": 0.20, "conv": 0.80, "daily_spend": 30000},
    "facebook": {"weight": 0.12, "conv": 0.75, "daily_spend": 18000},
    "email": {"weight": 0.08, "conv": 1.60, "daily_spend": 3000},
    "affiliate": {"weight": 0.10, "conv": 1.00, "daily_spend": 12000},
    "direct": {"weight": 0.20, "conv": 1.40, "daily_spend": 0},
}

DEVICES = {"android": 0.62, "ios": 0.14, "desktop_web": 0.14, "mobile_web": 0.10}

PAYMENT_METHODS = {"UPI": 0.48, "COD": 0.24, "CREDIT_CARD": 0.12, "DEBIT_CARD": 0.09, "WALLET": 0.07}
PAYMENT_GATEWAYS = {
    "UPI": ["Razorpay", "PhonePe PG", "Paytm PG"], "CREDIT_CARD": ["Razorpay", "PayU", "Cashfree"],
    "DEBIT_CARD": ["Razorpay", "PayU", "Cashfree"], "WALLET": ["Paytm PG", "PhonePe PG", "Amazon Pay"],
    "COD": ["COD"],
}
COURIERS = {"Delhivery": 0.34, "BlueDart": 0.20, "Ekart": 0.20, "DTDC": 0.12, "XpressBees": 0.14}

RETURN_REASONS = ["Size or fit issue", "Damaged in transit", "Wrong item delivered", "Quality not as expected",
                  "Changed my mind", "Item defective"]
ISSUE_CATEGORIES = ["Delivery delay", "Refund status", "Damaged product", "Wrong item", "Payment issue",
                    "Seller unresponsive"]
REVIEW_TEXTS = {
    1: ["Very poor quality, do not buy.", "Arrived damaged and late.", "Complete waste of money."],
    2: ["Not as described.", "Delivery took too long and packaging was bad.", "Below expectations."],
    3: ["Average product, okay for the price.", "Decent but nothing special.", "It works, delivery was slow."],
    4: ["Good product, value for money.", "Nice quality and quick delivery.", "Happy with the purchase."],
    5: ["Excellent! Highly recommended.", "Superb quality, paisa vasool.", "Loved it, fast delivery too."],
}

# --------------------------------------------------------------------------
# Behaviour: shoppers (Worker 1)
# --------------------------------------------------------------------------
MAX_ACTIVE_SESSIONS = 150
CLICK_TICK_SECONDS = 0.05          # base delay between clickstream steps at peak traffic
ANONYMOUS_SESSION_SHARE = 0.25     # browsing without login; cannot check out
LATE_EVENT_RATE = 0.03             # event_ts pushed 15-45 minutes into the past
LATE_EVENT_MINUTES = (15, 45)
VERY_LATE_EVENT_RATE = float(os.getenv("SIM_VERY_LATE_EVENT_RATE", "0.003"))   # phone was offline for hours
VERY_LATE_EVENT_MINUTES = (120, 360)
DUPLICATE_EVENT_RATE = 0.01        # same event_id sent twice
# Share of click events, new orders and new order items written with one deliberate defect, so the
# data quality rules in Databricks (databricks/sql/dq_rules.sql) have something to catch. 0 = clean data.
BAD_DATA_RATE = float(os.getenv("SIM_BAD_DATA_RATE", "0.05"))
PRODUCT_POPULARITY_SKEW = 0.9      # Zipf exponent: higher = sales concentrated in fewer products
BUY_BOX_CLICK_SHARE = 0.75         # shoppers mostly see the buy-box winner's offer

# Next-step probabilities per state; the remainder is "exit".
# add_to_cart and checkout_start are multiplied by the traffic source's conversion factor.
FUNNEL = {
    "session_start": {"search": 0.70, "view_item": 0.15},
    "search": {"view_item": 0.65, "search": 0.10},
    "view_item": {"add_to_cart": 0.20, "view_item": 0.30, "search": 0.15},
    "add_to_cart": {"checkout_start": 0.30, "view_item": 0.30},
}

# --------------------------------------------------------------------------
# Behaviour: sellers (Worker 2)
# --------------------------------------------------------------------------
SELLER_TICK_SECONDS = (1.0, 3.0)
SELLER_ACTIONS = {"price_drop": 0.55, "price_increase": 0.15, "restock": 0.30}
PRICE_DROP_RANGE = (0.01, 0.08)
PRICE_INCREASE_RANGE = (0.01, 0.05)
MIN_MARGIN_OVER_COST = 1.02        # sellers never price below cost + 2%
RESTOCK_UNITS = (20, 150)

# --------------------------------------------------------------------------
# Behaviour: order lifecycle (Worker 3). Time is compressed: minutes, not days.
# --------------------------------------------------------------------------
ORDER_TICK_SECONDS = 0.5
ORDER_STAGE_DELAY_SECONDS = 20     # an order rests at least this long between lifecycle steps
ORDERS_ADVANCED_PER_TICK = 25
PROMO_USE_RATE = 0.30
GIFT_WRAP_RATE = 0.10              # orders.gift_wrap: a column added after go-live (schema evolution example)
# Customers editing their address book: chance per order tick, then which action.
# A move changes the city of an address (a new version in the Silver history tables);
# a delete removes a spare address that no order uses (a real delete, soft-deleted in Silver).
ADDRESS_EVENT_RATE = 0.03
ADDRESS_ACTIONS = {"address_moved": 0.5, "address_added": 0.3, "address_deleted": 0.2}
PAYMENT_FAILURE_RATE = 0.08        # prepaid methods only
CANCEL_RATE = {"COD": 0.08, "PREPAID": 0.03}
PACK_PROB = 0.70                   # per item, per tick
SHIP_PROB = 0.60
DELIVER_PROB = 0.50
SLA_BREACH_RATE = {"TIER_1": 0.08, "TIER_2": 0.15, "TIER_3": 0.25}
RETURN_RATE = {"COD": 0.12, "PREPAID": 0.08}
RETURN_RATE_BREACH_UPLIFT = 0.05
REVIEW_RATE = 0.35
RATING_WEIGHTS_NORMAL = [0.05, 0.07, 0.13, 0.30, 0.45]     # ratings 1..5
RATING_WEIGHTS_BREACHED = [0.25, 0.20, 0.25, 0.18, 0.12]
TICKET_RATE = {"NORMAL": 0.06, "BREACHED": 0.20}
POST_SALE_RESOLVE_PROB = 0.60      # per pending return / ticket / payout, per tick
