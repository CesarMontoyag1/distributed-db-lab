-- ============================================================
-- COORDINATOR NODE INITIALIZATION
-- Role: Transaction Manager / 2PC Coordinator
-- Contains: Global transaction log, audit, FDW orchestration
-- ============================================================

-- Enable required extensions
CREATE EXTENSION IF NOT EXISTS postgres_fdw;
CREATE EXTENSION IF NOT EXISTS pg_stat_statements;
CREATE EXTENSION IF NOT EXISTS dblink;

-- ─────────────────────────────────────────────
-- SCHEMA: Global Transaction Management
-- ─────────────────────────────────────────────
CREATE SCHEMA IF NOT EXISTS txn_mgr;
CREATE SCHEMA IF NOT EXISTS audit;

-- Global Transaction Log (2PC coordinator state)
CREATE TABLE txn_mgr.distributed_transactions (
    txn_id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    global_xid      TEXT UNIQUE NOT NULL,
    status          TEXT NOT NULL CHECK (status IN ('STARTED','PREPARED','COMMITTED','ABORTED','UNCERTAIN')),
    coordinator     TEXT NOT NULL DEFAULT 'pg_coordinator',
    participants    JSONB NOT NULL DEFAULT '[]',
    started_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    prepared_at     TIMESTAMPTZ,
    completed_at    TIMESTAMPTZ,
    error_msg       TEXT,
    retry_count     INT DEFAULT 0
);

CREATE INDEX idx_dtxn_status ON txn_mgr.distributed_transactions(status);
CREATE INDEX idx_dtxn_started ON txn_mgr.distributed_transactions(started_at);

-- Prepared Transactions Monitor
CREATE TABLE txn_mgr.prepared_txn_monitor (
    id              SERIAL PRIMARY KEY,
    node_name       TEXT NOT NULL,
    gid             TEXT NOT NULL,
    prepared_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    resolved        BOOLEAN DEFAULT FALSE,
    resolved_at     TIMESTAMPTZ,
    action          TEXT CHECK (action IN ('COMMIT','ROLLBACK'))
);

-- Audit Log
CREATE TABLE audit.operation_log (
    id              BIGSERIAL PRIMARY KEY,
    txn_id          UUID,
    operation       TEXT NOT NULL,
    node            TEXT NOT NULL,
    table_name      TEXT,
    row_data        JSONB,
    status          TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- ─────────────────────────────────────────────
-- SCHEMA: Coordinator's own data (global view)
-- ─────────────────────────────────────────────
CREATE SCHEMA IF NOT EXISTS global_view;

-- Customer master (lives on coordinator)
CREATE TABLE global_view.customers (
    customer_id     SERIAL PRIMARY KEY,
    customer_name   TEXT NOT NULL,
    email           TEXT UNIQUE NOT NULL,
    credit_limit    NUMERIC(15,2) NOT NULL DEFAULT 10000.00,
    created_at      TIMESTAMPTZ DEFAULT NOW()
);

-- Insert seed customers
INSERT INTO global_view.customers (customer_name, email, credit_limit) VALUES
    ('Alice Johnson',    'alice@lab.com',   50000.00),
    ('Bob Smith',        'bob@lab.com',     25000.00),
    ('Carol Williams',   'carol@lab.com',   75000.00),
    ('David Brown',      'david@lab.com',   30000.00),
    ('Eve Davis',        'eve@lab.com',     100000.00);

-- ─────────────────────────────────────────────
-- FUNCTION: Register and track 2PC transactions
-- ─────────────────────────────────────────────
CREATE OR REPLACE FUNCTION txn_mgr.begin_distributed_txn(
    p_global_xid    TEXT,
    p_participants  JSONB DEFAULT '["pg_node1","pg_node2"]'
)
RETURNS UUID AS $$
DECLARE
    v_txn_id UUID;
BEGIN
    INSERT INTO txn_mgr.distributed_transactions
        (global_xid, status, participants)
    VALUES
        (p_global_xid, 'STARTED', p_participants)
    RETURNING txn_id INTO v_txn_id;
    RETURN v_txn_id;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE FUNCTION txn_mgr.update_txn_status(
    p_global_xid    TEXT,
    p_status        TEXT,
    p_error         TEXT DEFAULT NULL
)
RETURNS VOID AS $$
BEGIN
    UPDATE txn_mgr.distributed_transactions
    SET
        status = p_status,
        prepared_at = CASE WHEN p_status = 'PREPARED' THEN NOW() ELSE prepared_at END,
        completed_at = CASE WHEN p_status IN ('COMMITTED','ABORTED') THEN NOW() ELSE NULL END,
        error_msg = p_error
    WHERE global_xid = p_global_xid;
END;
$$ LANGUAGE plpgsql;

-- Function to recover uncertain/in-doubt transactions
CREATE OR REPLACE FUNCTION txn_mgr.recover_uncertain_transactions()
RETURNS TABLE(gid TEXT, action TEXT) AS $$
BEGIN
    RETURN QUERY
    SELECT
        dt.global_xid,
        CASE
            WHEN dt.prepared_at < NOW() - INTERVAL '5 minutes' THEN 'ROLLBACK'
            ELSE 'INVESTIGATE'
        END as action
    FROM txn_mgr.distributed_transactions dt
    WHERE dt.status IN ('PREPARED', 'UNCERTAIN')
      AND dt.started_at < NOW() - INTERVAL '2 minutes';
END;
$$ LANGUAGE plpgsql;

-- ─────────────────────────────────────────────
-- VIEW: System health dashboard
-- ─────────────────────────────────────────────
CREATE OR REPLACE VIEW txn_mgr.transaction_summary AS
SELECT
    status,
    COUNT(*) as count,
    AVG(EXTRACT(EPOCH FROM (COALESCE(completed_at, NOW()) - started_at))) AS avg_duration_secs,
    MAX(started_at) as latest
FROM txn_mgr.distributed_transactions
GROUP BY status;

COMMENT ON TABLE txn_mgr.distributed_transactions IS
    '2PC global transaction log - tracks all distributed transactions across nodes';
COMMENT ON TABLE audit.operation_log IS
    'Immutable audit trail of all distributed operations';
