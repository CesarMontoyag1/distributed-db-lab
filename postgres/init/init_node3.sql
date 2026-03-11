-- ============================================================
-- PostgreSQL Node 3 - Independent node for 2PC
-- ============================================================
CREATE EXTENSION IF NOT EXISTS pg_stat_statements;

CREATE TABLE IF NOT EXISTS accounts (
    account_id    SERIAL PRIMARY KEY,
    owner         VARCHAR(100) NOT NULL,
    balance       NUMERIC(15,2) NOT NULL DEFAULT 0.00,
    currency      CHAR(3) NOT NULL DEFAULT 'USD',
    created_at    TIMESTAMPTZ DEFAULT NOW(),
    updated_at    TIMESTAMPTZ DEFAULT NOW(),
    node_id       INT DEFAULT 3,
    CONSTRAINT balance_non_negative CHECK (balance >= 0)
);

CREATE TABLE IF NOT EXISTS transaction_log (
    log_id        SERIAL PRIMARY KEY,
    txn_xid       TEXT,
    from_account  INT,
    to_account    INT,
    amount        NUMERIC(15,2),
    status        VARCHAR(20) DEFAULT 'PENDING',
    phase         VARCHAR(20),
    node_id       INT DEFAULT 3,
    created_at    TIMESTAMPTZ DEFAULT NOW(),
    committed_at  TIMESTAMPTZ
);

INSERT INTO accounts (owner, balance, currency, node_id) VALUES
    ('Ivan',      9000.00, 'USD', 3),
    ('Judy',      4500.00, 'USD', 3),
    ('Karl',     20000.00, 'USD', 3);

CREATE OR REPLACE FUNCTION local_credit(
    p_account_id INT,
    p_amount NUMERIC,
    p_txn_id TEXT
) RETURNS BOOLEAN AS $$
BEGIN
    UPDATE accounts SET balance = balance + p_amount, updated_at = NOW()
    WHERE account_id = p_account_id;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'Account % not found on node 3', p_account_id;
    END IF;
    INSERT INTO transaction_log (txn_xid, to_account, amount, status, phase, node_id)
    VALUES (p_txn_id, p_account_id, p_amount, 'PREPARED', 'PHASE1', 3);
    RETURN TRUE;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE FUNCTION local_debit(
    p_account_id INT,
    p_amount NUMERIC,
    p_txn_id TEXT
) RETURNS BOOLEAN AS $$
DECLARE v_balance NUMERIC;
BEGIN
    SELECT balance INTO v_balance FROM accounts WHERE account_id = p_account_id FOR UPDATE;
    IF v_balance IS NULL THEN RAISE EXCEPTION 'Account % not found', p_account_id; END IF;
    IF v_balance < p_amount THEN RAISE EXCEPTION 'Insufficient funds on node3', p_account_id; END IF;
    UPDATE accounts SET balance = balance - p_amount, updated_at = NOW() WHERE account_id = p_account_id;
    INSERT INTO transaction_log (txn_xid, from_account, amount, status, phase, node_id)
    VALUES (p_txn_id, p_account_id, p_amount, 'PREPARED', 'PHASE1', 3);
    RETURN TRUE;
END;
$$ LANGUAGE plpgsql;

GRANT ALL ON ALL TABLES IN SCHEMA public TO pgadmin;
GRANT ALL ON ALL SEQUENCES IN SCHEMA public TO pgadmin;
GRANT ALL ON ALL FUNCTIONS IN SCHEMA public TO pgadmin;

\echo '✅ Node 3 (bankdb_node3) initialized'
