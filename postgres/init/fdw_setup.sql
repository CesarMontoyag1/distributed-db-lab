-- ============================================================
-- FOREIGN DATA WRAPPER SETUP
-- Connects Coordinator to participant nodes via FDW
-- Enables cross-node queries and distributed visibility
-- ============================================================

-- ─────────────────────────────────────────────
-- Create Foreign Servers (links to participant nodes)
-- ─────────────────────────────────────────────
CREATE SERVER IF NOT EXISTS node1_server
    FOREIGN DATA WRAPPER postgres_fdw
    OPTIONS (
        host 'pg_node1',
        port '5432',
        dbname 'node1_db',
        connect_timeout '10',
        keepalives '1',
        keepalives_idle '60'
    );

CREATE SERVER IF NOT EXISTS node2_server
    FOREIGN DATA WRAPPER postgres_fdw
    OPTIONS (
        host 'pg_node2',
        port '5432',
        dbname 'node2_db',
        connect_timeout '10',
        keepalives '1',
        keepalives_idle '60'
    );

-- Map users
CREATE USER MAPPING IF NOT EXISTS FOR admin
    SERVER node1_server
    OPTIONS (user 'admin', password 'lab_password');

CREATE USER MAPPING IF NOT EXISTS FOR admin
    SERVER node2_server
    OPTIONS (user 'admin', password 'lab_password');

-- ─────────────────────────────────────────────
-- Import foreign schemas (wait for nodes to init)
-- ─────────────────────────────────────────────
-- Note: Run 03_import_foreign.sql after all nodes are ready
-- The FDW import happens in the lab setup scripts

-- Create schema placeholders for foreign tables
CREATE SCHEMA IF NOT EXISTS node1_fdw;
CREATE SCHEMA IF NOT EXISTS node2_fdw;

-- ─────────────────────────────────────────────
-- FUNCTION: Cross-node query helper via dblink
-- ─────────────────────────────────────────────
CREATE OR REPLACE FUNCTION global_view.query_node(
    p_node      TEXT,  -- 'node1' or 'node2'
    p_query     TEXT
)
RETURNS SETOF RECORD AS $$
DECLARE
    v_conn TEXT;
BEGIN
    IF p_node = 'node1' THEN
        v_conn := 'host=pg_node1 port=5432 dbname=node1_db user=admin password=lab_password';
    ELSIF p_node = 'node2' THEN
        v_conn := 'host=pg_node2 port=5432 dbname=node2_db user=admin password=lab_password';
    ELSE
        RAISE EXCEPTION 'Unknown node: %', p_node;
    END IF;
    RETURN QUERY SELECT * FROM dblink(v_conn, p_query) AS t(result TEXT);
END;
$$ LANGUAGE plpgsql;
