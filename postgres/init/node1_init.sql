-- ============================================================
-- NODE 1 INITIALIZATION - Accounts / Banking Shard
-- Participant in 2PC transactions
-- ============================================================

CREATE EXTENSION IF NOT EXISTS pg_stat_statements;

CREATE SCHEMA IF NOT EXISTS banking;

-- Bank Accounts (sharded here)
CREATE TABLE banking.accounts (
    account_id      SERIAL PRIMARY KEY,
    customer_id     INT NOT NULL,
    account_number  TEXT UNIQUE NOT NULL,
    account_type    TEXT NOT NULL CHECK (account_type IN ('CHECKING','SAVINGS','CREDIT')),
    balance         NUMERIC(15,2) NOT NULL DEFAULT 0.00,
    currency        TEXT NOT NULL DEFAULT 'USD',
    status          TEXT NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE','FROZEN','CLOSED')),
    node_id         TEXT NOT NULL DEFAULT 'pg_node1',
    created_at      TIMESTAMPTZ DEFAULT NOW(),
    updated_at      TIMESTAMPTZ DEFAULT NOW(),
    CONSTRAINT positive_balance CHECK (balance >= 0 OR account_type = 'CREDIT')
);

CREATE INDEX idx_accounts_customer ON banking.accounts(customer_id);
CREATE INDEX idx_accounts_number ON banking.accounts(account_number);

-- Transaction ledger for this node
CREATE TABLE banking.account_transactions (
    txn_id          BIGSERIAL PRIMARY KEY,
    global_xid      TEXT,        -- Links to coordinator's 2PC ID
    account_id      INT NOT NULL REFERENCES banking.accounts(account_id),
    txn_type        TEXT NOT NULL CHECK (txn_type IN ('DEBIT','CREDIT','HOLD','RELEASE')),
    amount          NUMERIC(15,2) NOT NULL,
    balance_before  NUMERIC(15,2) NOT NULL,
    balance_after   NUMERIC(15,2) NOT NULL,
    description     TEXT,
    status          TEXT NOT NULL DEFAULT 'COMPLETED' CHECK (status IN ('PENDING','COMPLETED','ROLLED_BACK')),
    created_at      TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX idx_acct_txn_global ON banking.account_transactions(global_xid);
CREATE INDEX idx_acct_txn_account ON banking.account_transactions(account_id);

-- Trigger: auto-update updated_at
CREATE OR REPLACE FUNCTION banking.update_timestamp()
RETURNS TRIGGER AS $$
BEGIN NEW.updated_at = NOW(); RETURN NEW; END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_accounts_updated
    BEFORE UPDATE ON banking.accounts
    FOR EACH ROW EXECUTE FUNCTION banking.update_timestamp();

-- ─────────────────────────────────────────────
-- Seed Data
-- ─────────────────────────────────────────────
INSERT INTO banking.accounts (customer_id, account_number, account_type, balance) VALUES
    (1, 'ACC-001-ALICE-CHK',  'CHECKING', 15000.00),
    (1, 'ACC-002-ALICE-SAV',  'SAVINGS',  45000.00),
    (2, 'ACC-003-BOB-CHK',    'CHECKING', 8500.00),
    (2, 'ACC-004-BOB-SAV',    'SAVINGS',  12000.00),
    (3, 'ACC-005-CAROL-CHK',  'CHECKING', 30000.00),
    (4, 'ACC-006-DAVID-CHK',  'CHECKING', 5000.00),
    (5, 'ACC-007-EVE-CHK',    'CHECKING', 75000.00),
    (5, 'ACC-008-EVE-SAV',    'SAVINGS',  150000.00);

-- ─────────────────────────────────────────────
-- FUNCTION: Transfer funds (participant side of 2PC)
-- ─────────────────────────────────────────────
CREATE OR REPLACE FUNCTION banking.debit_account(
    p_account_number    TEXT,
    p_amount            NUMERIC,
    p_global_xid        TEXT,
    p_description       TEXT DEFAULT 'Transfer debit'
)
RETURNS JSONB AS $$
DECLARE
    v_account   banking.accounts%ROWTYPE;
    v_result    JSONB;
BEGIN
    -- Lock the row for update
    SELECT * INTO v_account
    FROM banking.accounts
    WHERE account_number = p_account_number
    FOR UPDATE;

    IF NOT FOUND THEN
        RAISE EXCEPTION 'Account not found: %', p_account_number;
    END IF;

    IF v_account.status != 'ACTIVE' THEN
        RAISE EXCEPTION 'Account % is not active (status: %)', p_account_number, v_account.status;
    END IF;

    IF v_account.balance < p_amount THEN
        RAISE EXCEPTION 'Insufficient funds. Balance: %, Required: %',
            v_account.balance, p_amount;
    END IF;

    -- Apply debit
    UPDATE banking.accounts
    SET balance = balance - p_amount
    WHERE account_number = p_account_number;

    -- Record in ledger
    INSERT INTO banking.account_transactions
        (global_xid, account_id, txn_type, amount, balance_before, balance_after, description)
    VALUES
        (p_global_xid, v_account.account_id, 'DEBIT', p_amount,
         v_account.balance, v_account.balance - p_amount, p_description);

    v_result := jsonb_build_object(
        'success', true,
        'account', p_account_number,
        'amount', p_amount,
        'balance_before', v_account.balance,
        'balance_after', v_account.balance - p_amount,
        'global_xid', p_global_xid
    );
    RETURN v_result;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE FUNCTION banking.credit_account(
    p_account_number    TEXT,
    p_amount            NUMERIC,
    p_global_xid        TEXT,
    p_description       TEXT DEFAULT 'Transfer credit'
)
RETURNS JSONB AS $$
DECLARE
    v_account   banking.accounts%ROWTYPE;
BEGIN
    SELECT * INTO v_account
    FROM banking.accounts
    WHERE account_number = p_account_number
    FOR UPDATE;

    IF NOT FOUND THEN
        RAISE EXCEPTION 'Account not found: %', p_account_number;
    END IF;

    UPDATE banking.accounts
    SET balance = balance + p_amount
    WHERE account_number = p_account_number;

    INSERT INTO banking.account_transactions
        (global_xid, account_id, txn_type, amount, balance_before, balance_after, description)
    VALUES
        (p_global_xid, v_account.account_id, 'CREDIT', p_amount,
         v_account.balance, v_account.balance + p_amount, p_description);

    RETURN jsonb_build_object(
        'success', true,
        'account', p_account_number,
        'balance_after', v_account.balance + p_amount
    );
END;
$$ LANGUAGE plpgsql;

-- Monitoring view
CREATE OR REPLACE VIEW banking.account_summary AS
SELECT
    a.account_id,
    a.account_number,
    a.account_type,
    a.balance,
    a.status,
    COUNT(t.txn_id) as txn_count,
    MAX(t.created_at) as last_txn
FROM banking.accounts a
LEFT JOIN banking.account_transactions t ON a.account_id = t.account_id
GROUP BY a.account_id, a.account_number, a.account_type, a.balance, a.status;
