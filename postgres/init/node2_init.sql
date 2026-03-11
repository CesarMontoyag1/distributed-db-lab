-- ============================================================
-- NODE 2 INITIALIZATION - Orders / Inventory Shard
-- Participant in 2PC transactions
-- ============================================================

CREATE EXTENSION IF NOT EXISTS pg_stat_statements;

CREATE SCHEMA IF NOT EXISTS commerce;

-- Product Inventory (sharded here)
CREATE TABLE commerce.products (
    product_id      SERIAL PRIMARY KEY,
    sku             TEXT UNIQUE NOT NULL,
    product_name    TEXT NOT NULL,
    category        TEXT NOT NULL,
    price           NUMERIC(10,2) NOT NULL,
    stock_qty       INT NOT NULL DEFAULT 0,
    reserved_qty    INT NOT NULL DEFAULT 0,
    node_id         TEXT NOT NULL DEFAULT 'pg_node2',
    updated_at      TIMESTAMPTZ DEFAULT NOW(),
    CONSTRAINT valid_stock CHECK (stock_qty >= 0),
    CONSTRAINT valid_reserved CHECK (reserved_qty >= 0),
    CONSTRAINT reserved_lte_stock CHECK (reserved_qty <= stock_qty)
);

CREATE INDEX idx_products_sku ON commerce.products(sku);
CREATE INDEX idx_products_category ON commerce.products(category);

-- Orders table (sharded here)
CREATE TABLE commerce.orders (
    order_id        BIGSERIAL PRIMARY KEY,
    global_xid      TEXT,           -- Links to 2PC transaction
    customer_id     INT NOT NULL,
    order_number    TEXT UNIQUE NOT NULL,
    status          TEXT NOT NULL DEFAULT 'PENDING'
                    CHECK (status IN ('PENDING','CONFIRMED','SHIPPED','CANCELLED','REFUNDED')),
    total_amount    NUMERIC(15,2) NOT NULL,
    payment_status  TEXT NOT NULL DEFAULT 'PENDING'
                    CHECK (payment_status IN ('PENDING','CAPTURED','REFUNDED','FAILED')),
    node_id         TEXT NOT NULL DEFAULT 'pg_node2',
    created_at      TIMESTAMPTZ DEFAULT NOW(),
    updated_at      TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX idx_orders_customer ON commerce.orders(customer_id);
CREATE INDEX idx_orders_global_xid ON commerce.orders(global_xid);

-- Order line items
CREATE TABLE commerce.order_items (
    item_id         BIGSERIAL PRIMARY KEY,
    order_id        BIGINT NOT NULL REFERENCES commerce.orders(order_id),
    product_id      INT NOT NULL REFERENCES commerce.products(product_id),
    quantity        INT NOT NULL,
    unit_price      NUMERIC(10,2) NOT NULL,
    subtotal        NUMERIC(12,2) GENERATED ALWAYS AS (quantity * unit_price) STORED
);

-- Inventory ledger
CREATE TABLE commerce.inventory_log (
    log_id          BIGSERIAL PRIMARY KEY,
    global_xid      TEXT,
    product_id      INT NOT NULL,
    operation       TEXT NOT NULL CHECK (operation IN ('RESERVE','RELEASE','DEDUCT','RESTOCK')),
    qty_change      INT NOT NULL,
    qty_before      INT NOT NULL,
    qty_after       INT NOT NULL,
    created_at      TIMESTAMPTZ DEFAULT NOW()
);

-- Triggers
CREATE OR REPLACE FUNCTION commerce.update_timestamp()
RETURNS TRIGGER AS $$
BEGIN NEW.updated_at = NOW(); RETURN NEW; END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_orders_updated
    BEFORE UPDATE ON commerce.orders
    FOR EACH ROW EXECUTE FUNCTION commerce.update_timestamp();

CREATE TRIGGER trg_products_updated
    BEFORE UPDATE ON commerce.products
    FOR EACH ROW EXECUTE FUNCTION commerce.update_timestamp();

-- ─────────────────────────────────────────────
-- Seed Data
-- ─────────────────────────────────────────────
INSERT INTO commerce.products (sku, product_name, category, price, stock_qty) VALUES
    ('LAPTOP-PRO-15',   'Professional Laptop 15"',    'Electronics',  1299.99, 50),
    ('PHONE-X-12',      'Smartphone Model X12',        'Electronics',   899.99, 100),
    ('HEADPHONE-NC',    'Noise Cancelling Headphones', 'Electronics',   299.99, 200),
    ('KEYBOARD-MECH',   'Mechanical Keyboard',         'Peripherals',   149.99, 300),
    ('MONITOR-4K-27',   '4K Monitor 27"',              'Peripherals',   499.99, 75),
    ('WEBCAM-HD',       'HD Webcam',                   'Peripherals',    79.99, 150),
    ('MOUSE-ERGO',      'Ergonomic Mouse',             'Peripherals',    59.99, 250),
    ('DESK-STAND',      'Adjustable Desk Stand',       'Furniture',     199.99, 80);

-- ─────────────────────────────────────────────
-- FUNCTION: Reserve inventory (2PC participant)
-- ─────────────────────────────────────────────
CREATE OR REPLACE FUNCTION commerce.reserve_inventory(
    p_sku           TEXT,
    p_quantity      INT,
    p_global_xid    TEXT
)
RETURNS JSONB AS $$
DECLARE
    v_product   commerce.products%ROWTYPE;
    v_available INT;
BEGIN
    SELECT * INTO v_product
    FROM commerce.products
    WHERE sku = p_sku
    FOR UPDATE;

    IF NOT FOUND THEN
        RAISE EXCEPTION 'Product not found: %', p_sku;
    END IF;

    v_available := v_product.stock_qty - v_product.reserved_qty;

    IF v_available < p_quantity THEN
        RAISE EXCEPTION 'Insufficient stock. Available: %, Requested: %',
            v_available, p_quantity;
    END IF;

    UPDATE commerce.products
    SET reserved_qty = reserved_qty + p_quantity
    WHERE sku = p_sku;

    INSERT INTO commerce.inventory_log
        (global_xid, product_id, operation, qty_change, qty_before, qty_after)
    VALUES
        (p_global_xid, v_product.product_id, 'RESERVE', p_quantity,
         v_product.stock_qty - v_product.reserved_qty,
         v_product.stock_qty - v_product.reserved_qty - p_quantity);

    RETURN jsonb_build_object(
        'success', true,
        'sku', p_sku,
        'reserved', p_quantity,
        'available_before', v_available,
        'available_after', v_available - p_quantity
    );
END;
$$ LANGUAGE plpgsql;

-- Create order (2PC participant)
CREATE OR REPLACE FUNCTION commerce.create_order(
    p_customer_id   INT,
    p_sku           TEXT,
    p_quantity      INT,
    p_global_xid    TEXT
)
RETURNS JSONB AS $$
DECLARE
    v_product       commerce.products%ROWTYPE;
    v_order_id      BIGINT;
    v_order_number  TEXT;
    v_total         NUMERIC;
BEGIN
    SELECT * INTO v_product FROM commerce.products WHERE sku = p_sku;

    v_order_number := 'ORD-' || to_char(NOW(), 'YYYYMMDD') || '-' ||
                      LPAD(nextval('commerce.orders_order_id_seq')::TEXT, 6, '0');
    v_total := v_product.price * p_quantity;

    INSERT INTO commerce.orders
        (global_xid, customer_id, order_number, total_amount, status, payment_status)
    VALUES
        (p_global_xid, p_customer_id, v_order_number, v_total, 'PENDING', 'PENDING')
    RETURNING order_id INTO v_order_id;

    INSERT INTO commerce.order_items
        (order_id, product_id, quantity, unit_price)
    VALUES
        (v_order_id, v_product.product_id, p_quantity, v_product.price);

    RETURN jsonb_build_object(
        'success', true,
        'order_id', v_order_id,
        'order_number', v_order_number,
        'total', v_total,
        'global_xid', p_global_xid
    );
END;
$$ LANGUAGE plpgsql;

-- Monitoring view
CREATE OR REPLACE VIEW commerce.inventory_status AS
SELECT
    product_id, sku, product_name, category,
    price, stock_qty,
    reserved_qty,
    stock_qty - reserved_qty AS available_qty
FROM commerce.products
ORDER BY category, product_name;
