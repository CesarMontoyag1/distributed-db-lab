-- ============================================================
-- PostgreSQL Primary - Database Initialization
-- Sets up: bank schema, replication user, FDW for 2PC
-- ============================================================

-- Create replication user
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'replicator') THEN
    CREATE USER replicator WITH REPLICATION ENCRYPTED PASSWORD 'replpassword';
  END IF;
END
$$;

-- Create monitoring user
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'monitor') THEN
    CREATE USER monitor WITH ENCRYPTED PASSWORD 'monpassword';
    GRANT pg_monitor TO monitor;
  END IF;
END
$$;

-- ============================================================
-- Bank Schema (for 2PC and consistency demos)
-- ============================================================
CREATE DATABASE bankdb_node1;

\c bankdb_node1

-- Extension for FDW (cross-node queries)
CREATE EXTENSION IF NOT EXISTS postgres_fdw;
CREATE EXTENSION IF NOT EXISTS pg_stat_statements;

-- ============================================================
-- Accounts table (local shard)
-- ============================================================
CREATE TABLE IF NOT EXISTS accounts (
    account_id    SERIAL PRIMARY KEY,
    owner         VARCHAR(100) NOT NULL,
    balance       NUMERIC(15,2) NOT NULL DEFAULT 0.00,
    currency      CHAR(3) NOT NULL DEFAULT 'USD',
    created_at    TIMESTAMPTZ DEFAULT NOW(),
    updated_at    TIMESTAMPTZ DEFAULT NOW(),
    node_id       INT DEFAULT 1,
    CONSTRAINT balance_non_negative CHECK (balance >= 0)
);

-- ============================================================
-- Transaction log (for 2PC audit)
-- ============================================================
CREATE TABLE IF NOT EXISTS transaction_log (
    log_id        SERIAL PRIMARY KEY,
    txn_id        UUID NOT NULL DEFAULT gen_random_uuid(),
    txn_xid       TEXT,           -- PREPARE TRANSACTION identifier
    from_account  INT,
    to_account    INT,
    amount        NUMERIC(15,2),
    status        VARCHAR(20) DEFAULT 'PENDING', -- PENDING, PREPARED, COMMITTED, ROLLED_BACK
    phase         VARCHAR(20),    -- PHASE1, PHASE2
    node_id       INT DEFAULT 1,
    created_at    TIMESTAMPTZ DEFAULT NOW(),
    committed_at  TIMESTAMPTZ
);

-- ============================================================
-- 2PC State tracking
-- ============================================================
CREATE TABLE IF NOT EXISTS distributed_txn_state (
    gxid          TEXT PRIMARY KEY,    -- Global transaction ID
    coordinator   VARCHAR(50),         -- Which node is coordinator
    participants  TEXT[],              -- Participant nodes
    status        VARCHAR(20) DEFAULT 'ACTIVE',
    started_at    TIMESTAMPTZ DEFAULT NOW(),
    completed_at  TIMESTAMPTZ,
    rollback_reason TEXT
);

-- ============================================================
-- Replication lag monitoring view
-- ============================================================
CREATE OR REPLACE VIEW replication_status AS
SELECT
    client_addr,
    application_name,
    state,
    sync_state,
    write_lag,
    flush_lag,
    replay_lag,
    CASE
        WHEN sync_state = 'sync' THEN 'SYNCHRONOUS (strict consistency)'
        WHEN sync_state = 'async' THEN 'ASYNCHRONOUS (eventual consistency)'
        ELSE sync_state
    END AS consistency_mode
FROM pg_stat_replication;

-- ============================================================
-- Seed data
-- ============================================================
INSERT INTO accounts (owner, balance, currency, node_id) VALUES
    ('Alice',    10000.00, 'USD', 1),
    ('Bob',       5000.00, 'USD', 1),
    ('Carol',    15000.00, 'USD', 1),
    ('Dave',      2500.00, 'USD', 1),
    ('Eve',       8000.00, 'USD', 1);

-- ============================================================
-- Helper functions
-- ============================================================

-- Get current balance
CREATE OR REPLACE FUNCTION get_balance(p_account_id INT)
RETURNS NUMERIC AS $$
    SELECT balance FROM accounts WHERE account_id = p_account_id;
$$ LANGUAGE SQL;

-- Local debit (used in 2PC)
CREATE OR REPLACE FUNCTION local_debit(
    p_account_id INT,
    p_amount NUMERIC,
    p_txn_id TEXT
) RETURNS BOOLEAN AS $$
DECLARE
    v_balance NUMERIC;
BEGIN
    SELECT balance INTO v_balance FROM accounts WHERE account_id = p_account_id FOR UPDATE;
    IF v_balance IS NULL THEN
        RAISE EXCEPTION 'Account % not found', p_account_id;
    END IF;
    IF v_balance < p_amount THEN
        RAISE EXCEPTION 'Insufficient funds: balance=%, amount=%', v_balance, p_amount;
    END IF;
    UPDATE accounts SET balance = balance - p_amount, updated_at = NOW()
    WHERE account_id = p_account_id;

    INSERT INTO transaction_log (txn_xid, from_account, amount, status, phase, node_id)
    VALUES (p_txn_id, p_account_id, p_amount, 'PREPARED', 'PHASE1', 1);

    RETURN TRUE;
END;
$$ LANGUAGE plpgsql;

-- Local credit (used in 2PC)
CREATE OR REPLACE FUNCTION local_credit(
    p_account_id INT,
    p_amount NUMERIC,
    p_txn_id TEXT
) RETURNS BOOLEAN AS $$
BEGIN
    UPDATE accounts SET balance = balance + p_amount, updated_at = NOW()
    WHERE account_id = p_account_id;

    INSERT INTO transaction_log (txn_xid, to_account, amount, status, phase, node_id)
    VALUES (p_txn_id, p_account_id, p_amount, 'PREPARED', 'PHASE1', 1);

    RETURN TRUE;
END;
$$ LANGUAGE plpgsql;

-- Update transaction log on commit/rollback
CREATE OR REPLACE FUNCTION finalize_txn(p_txn_id TEXT, p_status VARCHAR)
RETURNS VOID AS $$
BEGIN
    UPDATE transaction_log
    SET status = p_status, committed_at = NOW()
    WHERE txn_xid = p_txn_id;
END;
$$ LANGUAGE plpgsql;

GRANT ALL ON ALL TABLES IN SCHEMA public TO pgadmin;
GRANT ALL ON ALL SEQUENCES IN SCHEMA public TO pgadmin;
GRANT ALL ON ALL FUNCTIONS IN SCHEMA public TO pgadmin;

\echo '✅ Node 1 (bankdb_node1) initialized successfully'
