-- ============================================================
-- CockroachDB Cluster Schema
-- Strict Consistency + Raft Replication + Serializable Txns
-- ============================================================

-- Create database
CREATE DATABASE IF NOT EXISTS lab_db;
USE lab_db;

-- ─────────────────────────────────────────────
-- Banking schema (distributed across all nodes via Raft)
-- ─────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS accounts (
    account_id      UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    account_number  STRING UNIQUE NOT NULL,
    customer_name   STRING NOT NULL,
    balance         DECIMAL(15,2) NOT NULL DEFAULT 0.00,
    account_type    STRING NOT NULL DEFAULT 'CHECKING',
    status          STRING NOT NULL DEFAULT 'ACTIVE',
    created_at      TIMESTAMPTZ DEFAULT current_timestamp(),
    updated_at      TIMESTAMPTZ DEFAULT current_timestamp(),
    CONSTRAINT positive_balance CHECK (balance >= 0)
);

-- CockroachDB: Range-based sharding happens automatically
-- We can influence it with table localities and zone configs

CREATE TABLE IF NOT EXISTS transfers (
    transfer_id     UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    from_account    STRING NOT NULL,
    to_account      STRING NOT NULL,
    amount          DECIMAL(15,2) NOT NULL,
    status          STRING NOT NULL DEFAULT 'COMPLETED',
    description     STRING,
    executed_at     TIMESTAMPTZ DEFAULT current_timestamp(),
    node_executed   STRING DEFAULT crdb_internal.node_id()::STRING,
    INDEX idx_from_account (from_account),
    INDEX idx_to_account (to_account)
);

-- Orders (auto-distributed by CockroachDB Raft)
CREATE TABLE IF NOT EXISTS orders (
    order_id        UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    customer_name   STRING NOT NULL,
    product_sku     STRING NOT NULL,
    quantity        INT NOT NULL,
    unit_price      DECIMAL(10,2) NOT NULL,
    total_amount    DECIMAL(12,2) AS (quantity * unit_price) STORED,
    status          STRING NOT NULL DEFAULT 'PENDING',
    created_at      TIMESTAMPTZ DEFAULT current_timestamp()
);

-- Inventory
CREATE TABLE IF NOT EXISTS inventory (
    product_id      UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    sku             STRING UNIQUE NOT NULL,
    product_name    STRING NOT NULL,
    stock_qty       INT NOT NULL DEFAULT 0,
    reserved_qty    INT NOT NULL DEFAULT 0,
    price           DECIMAL(10,2) NOT NULL,
    CONSTRAINT valid_stock CHECK (stock_qty >= 0),
    CONSTRAINT valid_reserved CHECK (reserved_qty >= 0 AND reserved_qty <= stock_qty)
);

-- Node execution log (shows which Raft node handled each query)
CREATE TABLE IF NOT EXISTS execution_log (
    log_id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    operation       STRING NOT NULL,
    node_id         INT DEFAULT crdb_internal.node_id(),
    gateway_node    STRING DEFAULT gateway_region(),
    executed_at     TIMESTAMPTZ DEFAULT current_timestamp()
);

-- ─────────────────────────────────────────────
-- Seed Data
-- ─────────────────────────────────────────────
INSERT INTO accounts (account_number, customer_name, balance, account_type) VALUES
    ('CRDB-001', 'Alice Johnson',  50000.00, 'CHECKING'),
    ('CRDB-002', 'Bob Smith',      25000.00, 'SAVINGS'),
    ('CRDB-003', 'Carol Williams', 75000.00, 'CHECKING'),
    ('CRDB-004', 'David Brown',     5000.00, 'CHECKING'),
    ('CRDB-005', 'Eve Davis',     100000.00, 'SAVINGS')
ON CONFLICT (account_number) DO NOTHING;

INSERT INTO inventory (sku, product_name, stock_qty, price) VALUES
    ('LAPTOP-X1',   'Business Laptop X1',     50, 1299.99),
    ('PHONE-Y2',    'Smartphone Y2',          100,  899.99),
    ('TABLET-Z3',   'Tablet Z3',               75,  499.99),
    ('HEADSET-W4',  'Wireless Headset W4',    200,  199.99),
    ('MONITOR-V5',  '4K Monitor V5',           30,  699.99)
ON CONFLICT (sku) DO NOTHING;

-- Show cluster info
SELECT
    'Cluster initialized' as status,
    count(*) as accounts,
    (SELECT count(*) FROM inventory) as products
FROM accounts;
