-- ============================================================
-- CockroachDB Cluster Initialization
-- Demonstrates: Raft consensus, serializable transactions,
--               multi-region distribution, strict consistency
-- ============================================================

-- Create bank database
CREATE DATABASE IF NOT EXISTS bankdb;
USE bankdb;

-- ============================================================
-- Accounts table
-- CockroachDB automatically distributes ranges across nodes
-- via Raft consensus groups
-- ============================================================
CREATE TABLE IF NOT EXISTS accounts (
    account_id   UUID           DEFAULT gen_random_uuid() PRIMARY KEY,
    owner        STRING(100)    NOT NULL,
    balance      DECIMAL(15,2)  NOT NULL DEFAULT 0.00,
    currency     CHAR(3)        NOT NULL DEFAULT 'USD',
    region       STRING(50),
    created_at   TIMESTAMPTZ    DEFAULT now(),
    updated_at   TIMESTAMPTZ    DEFAULT now(),
    CONSTRAINT balance_positive CHECK (balance >= 0)
);

-- Add serial alias for easier demos
ALTER TABLE accounts ADD COLUMN IF NOT EXISTS seq_id INT DEFAULT unique_rowid();

-- ============================================================
-- Transaction history
-- ============================================================
CREATE TABLE IF NOT EXISTS transfers (
    transfer_id  UUID           DEFAULT gen_random_uuid() PRIMARY KEY,
    from_acct    UUID           NOT NULL REFERENCES accounts(account_id),
    to_acct      UUID           NOT NULL REFERENCES accounts(account_id),
    amount       DECIMAL(15,2)  NOT NULL,
    status       STRING(20)     DEFAULT 'completed',
    created_at   TIMESTAMPTZ    DEFAULT now(),
    node_hint    STRING(50),
    INDEX (from_acct),
    INDEX (to_acct)
);

-- ============================================================
-- Raft demo table: track which node processed each write
-- ============================================================
CREATE TABLE IF NOT EXISTS raft_demo (
    entry_id     SERIAL PRIMARY KEY,
    message      STRING,
    written_at   TIMESTAMPTZ DEFAULT now(),
    crdb_node    STRING DEFAULT crdb_internal.node_id()::STRING
);

-- ============================================================
-- Seed data
-- ============================================================
INSERT INTO accounts (owner, balance, currency, region) VALUES
    ('Alice',    10000.00, 'USD', 'us-east'),
    ('Bob',       5000.00, 'USD', 'us-east'),
    ('Carol',    15000.00, 'USD', 'us-west'),
    ('Dave',      2500.00, 'USD', 'eu-west'),
    ('Eve',       8000.00, 'USD', 'eu-west'),
    ('Frank',     7000.00, 'USD', 'us-east'),
    ('Grace',    12000.00, 'USD', 'us-west'),
    ('Heidi',     3500.00, 'USD', 'ap-south'),
    ('Ivan',      9000.00, 'USD', 'ap-south'),
    ('Judy',      4500.00, 'USD', 'us-west')
ON CONFLICT DO NOTHING;

-- ============================================================
-- Cluster configuration
-- ============================================================

-- Set replication factor to 3 (uses all 3 nodes)
ALTER RANGE default CONFIGURE ZONE USING num_replicas = 3;
ALTER DATABASE bankdb CONFIGURE ZONE USING num_replicas = 3;

-- Tune for demo environment
SET CLUSTER SETTING kv.raft.heartbeat_interval_ticks = 5;
SET CLUSTER SETTING server.time_until_store_dead = '1m30s';
SET CLUSTER SETTING kv.allocator.load_based_rebalancing = 2;

-- Enable statement diagnostics
SET CLUSTER SETTING sql.trace.txn.enable_threshold = '100ms';

-- ============================================================
-- Views for monitoring
-- ============================================================
CREATE OR REPLACE VIEW cluster_info AS
SELECT
    node_id,
    address,
    is_available,
    is_live,
    bytes_used,
    replicas_leaders,
    replicas_leaseholders
FROM crdb_internal.kv_store_status;

SELECT 'CockroachDB bankdb initialized' AS status;
SELECT count(*) AS accounts_created FROM accounts;
