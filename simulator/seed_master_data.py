"""Seed master data for the marketplace. Safe to re-run: does nothing if sellers already exist.

Usage:  python simulator/seed_master_data.py
"""
import random
import string
import sys
from datetime import date, timedelta
from decimal import Decimal

from faker import Faker
from psycopg2.extras import execute_values

import config

N_SELLERS = 50
N_PRODUCTS = 200
N_VARIANTS = 500
N_OFFERS = 1200
N_CUSTOMERS = 2000
N_PROMOS = 20

fake = Faker("en_IN")

# parent category -> {leaf category: (brands, product nouns, MRP range, size options, weight range in grams)}
CATALOG = {
    "Electronics": {
        "Smartphones": (["Redmi", "Realme", "Samsung", "OnePlus", "Vivo"], ["5G Smartphone", "Phone", "Smartphone Pro"],
                        (7999, 59999), ["64GB", "128GB", "256GB"], (160, 230)),
        "Audio": (["boAt", "Noise", "JBL", "Sony", "Zebronics"], ["Wireless Earbuds", "Bluetooth Speaker", "Neckband", "Headphones"],
                  (699, 9999), [None], (40, 900)),
    },
    "Fashion": {
        "Men's Clothing": (["Allen Solly", "Peter England", "Roadster", "U.S. Polo", "Manyavar"],
                           ["Cotton Shirt", "Slim Fit Jeans", "Kurta", "Polo T-Shirt"], (499, 3999), ["S", "M", "L", "XL"], (200, 700)),
        "Women's Clothing": (["Biba", "W", "Libas", "Aurelia", "Fabindia"],
                             ["Anarkali Kurta", "Silk Saree", "Printed Kurti", "Palazzo Set"], (599, 6999), ["S", "M", "L", "XL"], (200, 900)),
        "Footwear": (["Bata", "Campus", "Sparx", "Puma", "Woodland"], ["Running Shoes", "Sandals", "Sneakers", "Formal Shoes"],
                     (499, 5999), ["6", "7", "8", "9", "10"], (400, 1100)),
    },
    "Home & Kitchen": {
        "Kitchen Appliances": (["Prestige", "Pigeon", "Bajaj", "Philips", "Butterfly"],
                               ["Mixer Grinder", "Pressure Cooker", "Induction Cooktop", "Electric Kettle"], (899, 8999), [None], (900, 5000)),
        "Home Decor": (["Home Centre", "Urban Ladder", "Chumbak", "Nilkamal"], ["Wall Clock", "Cushion Cover Set", "Table Lamp", "Bedsheet"],
                       (299, 4999), [None], (200, 3000)),
    },
    "Beauty & Personal Care": {
        "Skincare": (["Mamaearth", "Himalaya", "Lakme", "Biotique", "Plum"], ["Face Wash", "Sunscreen SPF 50", "Face Serum", "Moisturiser"],
                     (149, 1499), ["50ml", "100ml", "200ml"], (80, 300)),
    },
    "Grocery": {
        "Staples": (["Tata Sampann", "Aashirvaad", "Fortune", "India Gate", "Patanjali"],
                    ["Basmati Rice", "Whole Wheat Atta", "Toor Dal", "Mustard Oil"], (99, 1299), ["1kg", "5kg"], (1000, 5000)),
        "Snacks & Beverages": (["Haldiram's", "Bikaji", "Tata Tea", "Nescafe", "Paper Boat"],
                               ["Namkeen Mix", "Premium Tea", "Instant Coffee", "Mango Drink Pack"], (49, 799), [None], (150, 1200)),
    },
}
COLORS = ["Black", "Blue", "Red", "White", "Green", "Grey", "Maroon", "Navy"]
ADJECTIVES = ["Classic", "Premium", "Essential", "Pro", "Lite", "Max", "Signature", "Everyday"]


def money(value):
    return Decimal(str(value)).quantize(Decimal("0.01"))


def weighted_choice(options):
    """options: dict {value: weight} -> one value."""
    return random.choices(list(options), weights=list(options.values()), k=1)[0]


def make_gstin(state_code):
    pan = "".join(random.choices(string.ascii_uppercase, k=5)) + "".join(random.choices(string.digits, k=4)) \
          + random.choice(string.ascii_uppercase)
    return f"{state_code}{pan}{random.randint(1, 9)}Z{random.choice(string.ascii_uppercase + string.digits)}"


def seed_sellers(cur):
    tiers = {tier: share for tier, (share, _) in config.SELLER_TIERS.items()}
    rows, gstins = [], set()
    for _ in range(N_SELLERS):
        city, state, code = random.choice(config.SELLER_HUBS)
        tier = weighted_choice(tiers)
        low, high = config.SELLER_TIERS[tier][1]
        gstin = make_gstin(code)
        while gstin in gstins:
            gstin = make_gstin(code)
        gstins.add(gstin)
        suffix = random.choice(["Traders", "Enterprises", "Retail", "Exports", "Impex", "Mart", "Store"])
        rows.append((f"{fake.last_name()} {suffix}", gstin, tier, round(random.uniform(low, high), 2), city, state,
                     round(random.uniform(3.2, 4.9), 2), "ACTIVE",
                     fake.date_time_between(start_date="-3y", end_date="-30d").astimezone()))
    returned = execute_values(cur, """INSERT INTO sellers (business_name, gstin, seller_tier, commission_rate, warehouse_city,
                           warehouse_state, rating, account_status, onboarded_at) VALUES %s RETURNING seller_id""", rows, fetch=True)
    return [r[0] for r in returned]


def seed_categories(cur):
    """5 parent + 10 leaf categories = 15. Returns {leaf_name: category_id}."""
    leaves = {}
    for parent, children in CATALOG.items():
        cur.execute("INSERT INTO categories (category_name) VALUES (%s) RETURNING category_id", (parent,))
        parent_id = cur.fetchone()[0]
        for leaf in children:
            cur.execute("INSERT INTO categories (category_name, parent_category_id) VALUES (%s, %s) RETURNING category_id",
                        (leaf, parent_id))
            leaves[leaf] = cur.fetchone()[0]
    return leaves


def seed_products(cur, leaves):
    specs = {leaf: spec for children in CATALOG.values() for leaf, spec in children.items()}
    leaf_names = list(leaves)
    rows, meta = [], []
    for i in range(N_PRODUCTS):
        leaf = leaf_names[i % len(leaf_names)]
        brands, nouns, (low, high), _, _ = specs[leaf]
        brand = random.choice(brands)
        mrp = money(int(random.uniform(low, high) // 10) * 10 + 9)
        rows.append((leaves[leaf], f"{brand} {random.choice(ADJECTIVES)} {random.choice(nouns)}", brand, mrp))
        meta.append((leaf, mrp))
    returned = execute_values(cur, "INSERT INTO products (category_id, product_name, brand, base_mrp) VALUES %s RETURNING product_id",
                              rows, fetch=True)
    ids = [r[0] for r in returned]
    return [(pid, leaf, mrp) for pid, (leaf, mrp) in zip(ids, meta)], specs


def seed_variants(cur, products, specs):
    # Two variants per product, plus a third for a random subset, to reach N_VARIANTS.
    per_product = {pid: 2 for pid, _, _ in products}
    for pid, _, _ in random.sample(products, N_VARIANTS - 2 * len(products)):
        per_product[pid] += 1
    rows, meta = [], []
    for pid, leaf, mrp in products:
        _, _, _, sizes, (w_low, w_high) = specs[leaf]
        combos = set()
        for n in range(per_product[pid]):
            combo = (random.choice(COLORS), random.choice(sizes))
            while combo in combos:
                combo = (random.choice(COLORS), random.choice(sizes))
            combos.add(combo)
            rows.append((pid, f"SKU-{pid:05d}-{n + 1}", combo[0], combo[1], random.randint(w_low, w_high)))
            meta.append(mrp)
    returned = execute_values(cur, """INSERT INTO product_variants (product_id, sku_code, color, size, weight_grams)
                                      VALUES %s RETURNING variant_id""", rows, fetch=True)
    return [(r[0], mrp) for r, mrp in zip(returned, meta)]


def seed_offers_and_inventory(cur, variants, seller_ids):
    # Two competing sellers per variant, plus a third for a random subset, to reach N_OFFERS.
    sellers_per_variant = {vid: 2 for vid, _ in variants}
    for vid, _ in random.sample(variants, N_OFFERS - 2 * len(variants)):
        sellers_per_variant[vid] += 1
    rows = []
    for vid, mrp in variants:
        prices = []
        for seller_id in random.sample(seller_ids, sellers_per_variant[vid]):
            price = money(float(mrp) * random.uniform(0.60, 0.95))
            cost = money(float(price) * random.uniform(0.60, 0.85))
            prices.append((price, seller_id, cost))
        winner = min(prices)[1]
        for price, seller_id, cost in prices:
            rows.append((seller_id, vid, price, cost, seller_id == winner))
    returned = execute_values(cur, """INSERT INTO seller_offers (seller_id, variant_id, offer_price, cost_price, is_buy_box_winner)
                                      VALUES %s RETURNING offer_id, seller_id, variant_id""", rows, fetch=True)
    inventory = [(offer_id, seller_id, variant_id, random.randint(40, 400)) for offer_id, seller_id, variant_id in returned]
    execute_values(cur, "INSERT INTO inventory (offer_id, seller_id, variant_id, stock_on_hand) VALUES %s", inventory)
    return len(rows)


def seed_customers(cur):
    segments = {"NEW": 0.35, "REGULAR": 0.40, "PLUS": 0.18, "VIP": 0.07}
    channels = {source: spec["weight"] for source, spec in config.UTM_SOURCES.items()}
    rows = []
    for i in range(N_CUSTOMERS):
        name = fake.name()
        slug = "".join(ch for ch in name.lower() if ch.isalpha())[:18]
        phone = "+91" + random.choice("6789") + "".join(random.choices(string.digits, k=9))
        rows.append((name, f"{slug}{i}@example.com", phone, weighted_choice(segments), weighted_choice(channels),
                     fake.date_time_between(start_date="-2y", end_date="now").astimezone()))
    returned = execute_values(cur, """INSERT INTO customers (full_name, email, phone, loyalty_segment, acquisition_channel, created_at)
                                      VALUES %s RETURNING customer_id""", rows, fetch=True)
    customer_ids = [r[0] for r in returned]

    city_weights = [c[3] for c in config.CITIES]
    addresses = []
    for customer_id in customer_ids:
        kinds = ["HOME"] + (["WORK"] if random.random() < 0.30 else [])
        for kind in kinds:
            city, state, tier, _ = random.choices(config.CITIES, weights=city_weights, k=1)[0]
            addresses.append((customer_id, kind, city, state, tier, str(random.randint(110001, 855999))))
    execute_values(cur, """INSERT INTO customer_addresses (customer_id, address_type, city, state, city_tier, pincode)
                           VALUES %s""", addresses)
    return len(customer_ids), len(addresses)


def seed_promotions(cur):
    rows, codes = [], set()
    words = ["FESTIVE", "DIWALI", "WELCOME", "SAVE", "BIGSALE", "MONSOON", "FLASH", "SUPER", "INDIA", "FIRST"]
    while len(rows) < N_PROMOS:
        if random.random() < 0.6:
            value = random.choice([5, 10, 15, 20, 25])
            code, kind = f"{random.choice(words)}{value}", "PERCENT"
        else:
            value = random.choice([50, 100, 150, 200, 300, 500])
            code, kind = f"{random.choice(words)}FLAT{value}", "FLAT"
        if code in codes:
            continue
        codes.add(code)
        rows.append((code, kind, value, random.choice([0, 299, 499, 999, 1499]), random.random() < 0.85))
    execute_values(cur, "INSERT INTO promotions (promo_code, discount_type, discount_value, min_order_value, is_active) VALUES %s", rows)


def ensure_marketing_spend(cur, days_back=0):
    """Insert one spend row per utm_source per day (today and optionally earlier days). Idempotent."""
    rows = []
    for offset in range(days_back + 1):
        day = date.today() - timedelta(days=offset)
        for source, spec in config.UTM_SOURCES.items():
            amount = money(spec["daily_spend"] * random.uniform(0.85, 1.15))
            rows.append((day, source, amount))
    execute_values(cur, """INSERT INTO marketing_spend (spend_date, utm_source, spend_amount) VALUES %s
                           ON CONFLICT (spend_date, utm_source) DO NOTHING""", rows)


def main():
    conn = config.pg_connect("seed_master_data")
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM sellers")
            if cur.fetchone()[0] > 0:
                print("Master data already present - nothing to do.")
                return 0
            seller_ids = seed_sellers(cur)
            leaves = seed_categories(cur)
            products, specs = seed_products(cur, leaves)
            variants = seed_variants(cur, products, specs)
            n_offers = seed_offers_and_inventory(cur, variants, seller_ids)
            n_customers, n_addresses = seed_customers(cur)
            seed_promotions(cur)
            ensure_marketing_spend(cur, days_back=6)
        conn.commit()
        print(f"Seeded: {len(seller_ids)} sellers, 15 categories, {len(products)} products, {len(variants)} variants, "
              f"{n_offers} offers + inventory, {n_customers} customers, {n_addresses} addresses, {N_PROMOS} promotions, "
              f"7 days of marketing spend.")
        return 0
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


if __name__ == "__main__":
    sys.exit(main())
