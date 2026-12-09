-- Multi-vendor e-commerce marketplace schema (Indian market).
-- 20 tables captured by Debezium + 1 heartbeat table that is not captured.
-- Conventions: money is NUMERIC(18,2); every timestamp is TIMESTAMPTZ.

-- =====================================================================
-- 1. Catalog & Sellers
-- =====================================================================
CREATE TABLE sellers (
    seller_id        BIGSERIAL PRIMARY KEY,
    business_name    TEXT          NOT NULL,
    gstin            VARCHAR(15)   NOT NULL UNIQUE,
    seller_tier      TEXT          NOT NULL CHECK (seller_tier IN ('PLATINUM', 'GOLD', 'SILVER', 'BRONZE')),
    commission_rate  NUMERIC(5,2)  NOT NULL,            -- percent of line value
    warehouse_city   TEXT          NOT NULL,
    warehouse_state  TEXT          NOT NULL,
    rating           NUMERIC(3,2)  NOT NULL DEFAULT 4.00,
    account_status   TEXT          NOT NULL DEFAULT 'ACTIVE' CHECK (account_status IN ('ACTIVE', 'SUSPENDED', 'ON_HOLD')),
    onboarded_at     TIMESTAMPTZ   NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ   NOT NULL DEFAULT now()
);

CREATE TABLE categories (
    category_id         BIGSERIAL PRIMARY KEY,
    category_name       TEXT NOT NULL,
    parent_category_id  BIGINT REFERENCES categories (category_id)
);

CREATE TABLE products (
    product_id    BIGSERIAL PRIMARY KEY,
    category_id   BIGINT        NOT NULL REFERENCES categories (category_id),
    product_name  TEXT          NOT NULL,
    brand         TEXT          NOT NULL,
    base_mrp      NUMERIC(18,2) NOT NULL,
    created_at    TIMESTAMPTZ   NOT NULL DEFAULT now()
);

CREATE TABLE product_variants (
    variant_id    BIGSERIAL PRIMARY KEY,
    product_id    BIGINT  NOT NULL REFERENCES products (product_id),
    sku_code      TEXT    NOT NULL UNIQUE,
    color         TEXT,
    size          TEXT,
    weight_grams  INTEGER NOT NULL
);

CREATE TABLE seller_offers (
    offer_id           BIGSERIAL PRIMARY KEY,
    seller_id          BIGINT        NOT NULL REFERENCES sellers (seller_id),
    variant_id         BIGINT        NOT NULL REFERENCES product_variants (variant_id),
    offer_price        NUMERIC(18,2) NOT NULL,
    cost_price         NUMERIC(18,2) NOT NULL,
    is_buy_box_winner  BOOLEAN       NOT NULL DEFAULT FALSE,
    is_active          BOOLEAN       NOT NULL DEFAULT TRUE,
    updated_at         TIMESTAMPTZ   NOT NULL DEFAULT now(),
    UNIQUE (seller_id, variant_id)
);
CREATE INDEX idx_seller_offers_variant ON seller_offers (variant_id);

CREATE TABLE inventory (
    inventory_id    BIGSERIAL PRIMARY KEY,
    offer_id        BIGINT      NOT NULL UNIQUE REFERENCES seller_offers (offer_id),
    seller_id       BIGINT      NOT NULL REFERENCES sellers (seller_id),
    variant_id      BIGINT      NOT NULL REFERENCES product_variants (variant_id),
    stock_on_hand   INTEGER     NOT NULL CHECK (stock_on_hand >= 0),
    reserved_stock  INTEGER     NOT NULL DEFAULT 0,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- =====================================================================
-- 2. Customers
-- =====================================================================
CREATE TABLE customers (
    customer_id          BIGSERIAL PRIMARY KEY,
    full_name            TEXT        NOT NULL,
    email                TEXT        NOT NULL UNIQUE,
    phone                TEXT        NOT NULL,
    loyalty_segment      TEXT        NOT NULL CHECK (loyalty_segment IN ('NEW', 'REGULAR', 'PLUS', 'VIP')),
    acquisition_channel  TEXT        NOT NULL,
    created_at           TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE customer_addresses (
    address_id    BIGSERIAL PRIMARY KEY,
    customer_id   BIGINT NOT NULL REFERENCES customers (customer_id),
    address_type  TEXT   NOT NULL CHECK (address_type IN ('HOME', 'WORK', 'OTHER')),
    city          TEXT   NOT NULL,
    state         TEXT   NOT NULL,
    city_tier     TEXT   NOT NULL CHECK (city_tier IN ('TIER_1', 'TIER_2', 'TIER_3')),
    pincode       VARCHAR(6) NOT NULL
);
CREATE INDEX idx_customer_addresses_customer ON customer_addresses (customer_id);

-- =====================================================================
-- 3. Promotions & Carts
-- =====================================================================
CREATE TABLE promotions (
    promo_id         BIGSERIAL PRIMARY KEY,
    promo_code       TEXT          NOT NULL UNIQUE,
    discount_type    TEXT          NOT NULL CHECK (discount_type IN ('PERCENT', 'FLAT')),
    discount_value   NUMERIC(18,2) NOT NULL,
    min_order_value  NUMERIC(18,2) NOT NULL DEFAULT 0,
    is_active        BOOLEAN       NOT NULL DEFAULT TRUE
);

CREATE TABLE carts (
    cart_id      BIGSERIAL PRIMARY KEY,
    customer_id  BIGINT      NOT NULL REFERENCES customers (customer_id),
    cart_status  TEXT        NOT NULL CHECK (cart_status IN ('ACTIVE', 'CONVERTED', 'ABANDONED')),
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_carts_status_updated ON carts (cart_status, updated_at);

CREATE TABLE cart_items (
    cart_item_id  BIGSERIAL PRIMARY KEY,
    cart_id       BIGINT      NOT NULL REFERENCES carts (cart_id),
    offer_id      BIGINT      NOT NULL REFERENCES seller_offers (offer_id),
    quantity      INTEGER     NOT NULL CHECK (quantity > 0),
    added_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_cart_items_cart ON cart_items (cart_id);

-- =====================================================================
-- 4. Orders & Financial Ledger
-- =====================================================================
CREATE TABLE orders (
    order_id         BIGSERIAL PRIMARY KEY,
    customer_id      BIGINT        REFERENCES customers (customer_id),   -- nullable on purpose, see note below
    address_id       BIGINT        NOT NULL REFERENCES customer_addresses (address_id),
    promo_id         BIGINT        REFERENCES promotions (promo_id),
    session_id       TEXT,                               -- links the order to its clickstream session
    utm_source       TEXT,
    order_status     TEXT          NOT NULL,             -- CREATED, CONFIRMED, PARTIALLY_SHIPPED, DELIVERED, CANCELLED
    gross_amount     NUMERIC(18,2) NOT NULL,
    discount_amount  NUMERIC(18,2) NOT NULL DEFAULT 0,
    net_amount       NUMERIC(18,2) NOT NULL,
    shipping_city    TEXT          NOT NULL,
    shipping_state   TEXT          NOT NULL,
    created_at       TIMESTAMPTZ   NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ   NOT NULL DEFAULT now(),
    closed_at        TIMESTAMPTZ,                        -- set once the whole lifecycle is finished; purge signal
    gift_wrap        BOOLEAN       NOT NULL DEFAULT FALSE -- added after go-live; Silver picks it up by schema evolution
);
-- orders.customer_id, orders.order_status, order_items.order_id and order_items.quantity are not
-- enforced here on purpose: the simulator writes a small share of bad rows (SIM_BAD_DATA_RATE) and
-- corrects them at once, so the data quality rules in Databricks have real failures to catch.
CREATE INDEX idx_orders_open   ON orders (updated_at) WHERE closed_at IS NULL;
CREATE INDEX idx_orders_closed ON orders (closed_at)  WHERE closed_at IS NOT NULL;

CREATE TABLE order_items (
    order_item_id   BIGSERIAL PRIMARY KEY,
    order_id        BIGINT        REFERENCES orders (order_id),
    offer_id        BIGINT        NOT NULL REFERENCES seller_offers (offer_id),
    seller_id       BIGINT        NOT NULL REFERENCES sellers (seller_id),
    variant_id      BIGINT        NOT NULL REFERENCES product_variants (variant_id),
    quantity        INTEGER       NOT NULL,
    unit_price      NUMERIC(18,2) NOT NULL,
    commission_fee  NUMERIC(18,2) NOT NULL,
    item_status     TEXT          NOT NULL CHECK (item_status IN ('PENDING_PACK', 'PACKED', 'SHIPPED', 'DELIVERED', 'RETURN_REQUESTED', 'RETURNED')),
    updated_at      TIMESTAMPTZ   NOT NULL DEFAULT now()
);
CREATE INDEX idx_order_items_order ON order_items (order_id);

CREATE TABLE payments (
    payment_id      BIGSERIAL PRIMARY KEY,
    order_id        BIGINT NOT NULL REFERENCES orders (order_id),
    payment_method  TEXT   NOT NULL CHECK (payment_method IN ('UPI', 'CREDIT_CARD', 'DEBIT_CARD', 'COD', 'WALLET')),
    payment_status  TEXT   NOT NULL CHECK (payment_status IN ('INITIATED', 'SUCCESS', 'FAILED', 'REFUNDED')),
    gateway_name    TEXT   NOT NULL,
    paid_at         TIMESTAMPTZ
);
CREATE INDEX idx_payments_order ON payments (order_id);

CREATE TABLE seller_payouts (
    payout_id          BIGSERIAL PRIMARY KEY,
    seller_id          BIGINT        NOT NULL REFERENCES sellers (seller_id),
    order_item_id      BIGINT        NOT NULL REFERENCES order_items (order_item_id),
    net_payout_amount  NUMERIC(18,2) NOT NULL,
    payout_status      TEXT          NOT NULL CHECK (payout_status IN ('PENDING', 'PROCESSED', 'HELD')),
    settled_at         TIMESTAMPTZ
);
CREATE INDEX idx_seller_payouts_item ON seller_payouts (order_item_id);

-- =====================================================================
-- 5. Logistics & Post-Sale CRM
-- =====================================================================
CREATE TABLE shipments (
    shipment_id      BIGSERIAL PRIMARY KEY,
    order_item_id    BIGINT  NOT NULL REFERENCES order_items (order_item_id),
    seller_id        BIGINT  NOT NULL REFERENCES sellers (seller_id),
    courier_partner  TEXT    NOT NULL,
    awb_number       TEXT    NOT NULL,
    sla_breached     BOOLEAN NOT NULL DEFAULT FALSE,
    shipped_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    delivered_at     TIMESTAMPTZ
);
CREATE INDEX idx_shipments_item ON shipments (order_item_id);

CREATE TABLE returns_refunds (
    return_id      BIGSERIAL PRIMARY KEY,
    order_item_id  BIGINT        NOT NULL REFERENCES order_items (order_item_id),
    return_reason  TEXT          NOT NULL,
    refund_amount  NUMERIC(18,2) NOT NULL,
    refund_status  TEXT          NOT NULL CHECK (refund_status IN ('REQUESTED', 'REFUNDED', 'REJECTED')),
    requested_at   TIMESTAMPTZ   NOT NULL DEFAULT now()
);
CREATE INDEX idx_returns_refunds_item ON returns_refunds (order_item_id);

CREATE TABLE product_reviews (
    review_id      BIGSERIAL PRIMARY KEY,
    order_item_id  BIGINT   NOT NULL REFERENCES order_items (order_item_id),
    customer_id    BIGINT   NOT NULL REFERENCES customers (customer_id),
    variant_id     BIGINT   NOT NULL REFERENCES product_variants (variant_id),
    seller_id      BIGINT   NOT NULL REFERENCES sellers (seller_id),
    rating         SMALLINT NOT NULL CHECK (rating BETWEEN 1 AND 5),
    review_text    TEXT,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_product_reviews_item ON product_reviews (order_item_id);

CREATE TABLE support_tickets (
    ticket_id             BIGSERIAL PRIMARY KEY,
    order_item_id         BIGINT NOT NULL REFERENCES order_items (order_item_id),
    customer_id           BIGINT NOT NULL REFERENCES customers (customer_id),
    seller_id             BIGINT NOT NULL REFERENCES sellers (seller_id),
    issue_category        TEXT   NOT NULL,
    ticket_status         TEXT   NOT NULL CHECK (ticket_status IN ('OPEN', 'RESOLVED')),
    resolution_time_mins  INTEGER,
    created_at            TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_support_tickets_item ON support_tickets (order_item_id);

-- =====================================================================
-- 6. Marketing
-- =====================================================================
CREATE TABLE marketing_spend (
    spend_id      BIGSERIAL PRIMARY KEY,
    spend_date    DATE          NOT NULL,
    utm_source    TEXT          NOT NULL,
    spend_amount  NUMERIC(18,2) NOT NULL,
    UNIQUE (spend_date, utm_source)
);

-- =====================================================================
-- Not captured by CDC: written only by Debezium's heartbeat query
-- =====================================================================
CREATE TABLE debezium_heartbeat (
    id  INTEGER PRIMARY KEY,
    ts  TIMESTAMPTZ NOT NULL
);
