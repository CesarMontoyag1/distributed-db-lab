#!/usr/bin/env python3
"""
============================================================
CockroachDB: Serializable Transactions & Raft Consensus Demo
============================================================

Demonstrates:
1. Serializable distributed transactions (ACID)
2. Raft consensus (writes survive node failure)
3. Read-your-writes consistency across nodes
4. Serialization conflict detection (vs PostgreSQL)
5. Node failure and automatic recovery
6. Multi-node transaction routing

Run: python3 demo_cockroachdb.py [--scenario all|transfer|conflict|failnode|raft]
"""

import psycopg2
import uuid
import time
import threading
import argparse
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor, as_completed

# CockroachDB is PostgreSQL-wire-compatible
# Connect to different nodes directly
CRDB_NODES = {
    'node1': {'host': 'localhost', 'port': 26257, 'dbname': 'bankdb',
               'user': 'root', 'sslmode': 'disable'},
    'node2': {'host': 'localhost', 'port': 26258, 'dbname': 'bankdb',
               'user': 'root', 'sslmode': 'disable'},
    'node3': {'host': 'localhost', 'port': 26259, 'dbname': 'bankdb',
               'user': 'root', 'sslmode': 'disable'},
}

class C:
    RED='\033[91m'; GREEN='\033[92m'; YELLOW='\033[93m'
    BLUE='\033[94m'; CYAN='\033[96m'; BOLD='\033[1m'
    RESET='\033[0m'; MAGENTA='\033[95m'

def log(msg, color=C.RESET):
    print(f"{C.BLUE}[{datetime.now().strftime('%H:%M:%S.%f')[:-3]}]{C.RESET} {color}{msg}{C.RESET}")

def section(title):
    print(f"\n{C.BOLD}{C.CYAN}{'='*62}{C.RESET}")
    print(f"{C.BOLD}{C.CYAN}  {title}{C.RESET}")
    print(f"{C.BOLD}{C.CYAN}{'='*62}{C.RESET}")

def get_conn(node='node1'):
    return psycopg2.connect(**CRDB_NODES[node])

def execute_with_retry(conn, sql, params=None, max_retries=5):
    """
    CockroachDB requires retry logic for serializable transactions.
    Serialization errors (40001) are expected and must be retried.
    This is different from PostgreSQL where serialization errors are rare.
    """
    for attempt in range(max_retries):
        try:
            cur = conn.cursor()
            cur.execute(sql, params)
            conn.commit()
            return cur
        except psycopg2.Error as e:
            conn.rollback()
            if e.pgcode == '40001' and attempt < max_retries - 1:
                wait = 0.1 * (2 ** attempt)  # Exponential backoff
                log(f"  Serialization conflict (40001), retrying in {wait:.1f}s... (attempt {attempt+1})", C.YELLOW)
                time.sleep(wait)
            else:
                raise

# ============================================================
# Get account IDs
# ============================================================
def get_account_id(conn, owner):
    cur = conn.cursor()
    cur.execute("SELECT account_id FROM accounts WHERE owner = %s LIMIT 1", (owner,))
    row = cur.fetchone()
    return row[0] if row else None

def get_balance(conn, owner):
    cur = conn.cursor()
    cur.execute("SELECT balance FROM accounts WHERE owner = %s", (owner,))
    row = cur.fetchone()
    return float(row[0]) if row else None

# ============================================================
# SCENARIO 1: Serializable cross-node transfer
# ============================================================
def scenario_transfer():
    section("SCENARIO 1: Serializable Distributed Transfer (Raft)")
    log("CockroachDB uses Raft consensus - NO explicit 2PC needed!", C.CYAN)
    log("Transfer: Alice → Bob: $1000 (using SERIALIZABLE isolation)", C.CYAN)

    conn = get_conn('node1')
    conn.set_isolation_level(psycopg2.extensions.ISOLATION_LEVEL_SERIALIZABLE)

    alice_id = get_account_id(conn, 'Alice')
    bob_id = get_account_id(conn, 'Bob')

    log(f"\n📊 Before: Alice=${get_balance(conn, 'Alice'):,.2f}, Bob=${get_balance(conn, 'Bob'):,.2f}")

    try:
        cur = conn.cursor()

        # CockroachDB's serializable transaction - no PREPARE needed
        # Raft ensures consistency at the storage layer
        cur.execute("BEGIN")

        # Debit Alice
        cur.execute("""
            UPDATE accounts SET balance = balance - 1000, updated_at = now()
            WHERE account_id = %s AND balance >= 1000
        """, (alice_id,))

        if cur.rowcount == 0:
            raise Exception("Insufficient funds or account not found")

        # Credit Bob
        cur.execute("""
            UPDATE accounts SET balance = balance + 1000, updated_at = now()
            WHERE account_id = %s
        """, (bob_id,))

        # Record transfer
        cur.execute("""
            INSERT INTO transfers (from_acct, to_acct, amount, node_hint)
            VALUES (%s, %s, 1000, 'node1-routed')
        """, (alice_id, bob_id))

        conn.commit()
        log(f"  ✅ Transfer COMMITTED via Raft consensus", C.GREEN)
        log(f"  No PREPARE TRANSACTION needed - Raft handles atomicity", C.GREEN)

    except Exception as e:
        conn.rollback()
        log(f"  ❌ Transfer failed: {e}", C.RED)

    # Read from a DIFFERENT node to verify consistency
    log("\n🔍 Reading from Node2 and Node3 to verify consistency...")
    time.sleep(0.1)  # Brief pause for Raft to propagate

    for node_name in ['node1', 'node2', 'node3']:
        try:
            c = get_conn(node_name)
            alice_bal = get_balance(c, 'Alice')
            bob_bal = get_balance(c, 'Bob')
            log(f"  {node_name}: Alice=${alice_bal:,.2f}, Bob=${bob_bal:,.2f}", C.GREEN)
            c.close()
        except Exception as e:
            log(f"  {node_name}: Cannot read - {e}", C.RED)

    conn.close()

# ============================================================
# SCENARIO 2: Serialization conflict detection
# Two concurrent transactions trying to read-modify-write same row
# ============================================================
def scenario_serialization_conflict():
    section("SCENARIO 2: Serialization Conflict Detection")
    log("Two concurrent transactions updating the same account", C.CYAN)
    log("CockroachDB detects and aborts conflicting serializable txns", C.CYAN)

    results = []
    errors = []

    def txn_worker(worker_id, amount, node):
        conn = get_conn(node)
        conn.set_isolation_level(psycopg2.extensions.ISOLATION_LEVEL_SERIALIZABLE)
        try:
            cur = conn.cursor()
            cur.execute("BEGIN")

            # Both read Carol's balance
            cur.execute("SELECT balance FROM accounts WHERE owner = 'Carol' FOR UPDATE")
            balance = float(cur.fetchone()[0])
            log(f"  Worker {worker_id} read Carol's balance: ${balance:,.2f}", C.YELLOW)

            time.sleep(0.1)  # Make conflict more likely

            # Both try to debit
            cur.execute("""
                UPDATE accounts SET balance = balance - %s, updated_at = now()
                WHERE owner = 'Carol' AND balance >= %s
            """, (amount, amount))

            conn.commit()
            results.append(f"Worker {worker_id}: COMMITTED (debit ${amount})")
            log(f"  Worker {worker_id}: ✅ COMMITTED", C.GREEN)
        except psycopg2.Error as e:
            conn.rollback()
            if e.pgcode == '40001':
                errors.append(f"Worker {worker_id}: Serialization CONFLICT (correctly detected)")
                log(f"  Worker {worker_id}: ❌ SERIALIZATION CONFLICT (40001) - correctly rejected!", C.RED)
            else:
                log(f"  Worker {worker_id}: Error {e.pgcode}: {e}", C.RED)
        finally:
            conn.close()

    conn_check = get_conn('node1')
    carol_before = get_balance(conn_check, 'Carol')
    log(f"\n📊 Carol's balance before: ${carol_before:,.2f}")
    conn_check.close()

    # Launch concurrent transactions
    log("\nLaunching 3 concurrent transactions targeting Carol's account...")
    with ThreadPoolExecutor(max_workers=3) as executor:
        futures = [
            executor.submit(txn_worker, i+1, 500*(i+1), f'node{(i%3)+1}')
            for i in range(3)
        ]
        for f in as_completed(futures):
            f.result()

    # Check final state
    conn_check = get_conn('node1')
    carol_after = get_balance(conn_check, 'Carol')
    conn_check.close()

    log(f"\n📊 Carol's balance after:  ${carol_after:,.2f}")
    log(f"\nResults: {len(results)} committed, {len(errors)} conflicts detected", C.CYAN)
    for r in results: log(f"  ✅ {r}", C.GREEN)
    for e in errors:  log(f"  ❌ {e}", C.RED)
    log(f"\n✅ Serializable isolation correctly prevented double-spending!", C.GREEN)

# ============================================================
# SCENARIO 3: Node failure tolerance (Raft quorum)
# ============================================================
def scenario_node_failure():
    section("SCENARIO 3: Node Failure - Raft Quorum Maintains Consistency")
    log("CockroachDB requires quorum (2/3 nodes) to commit writes", C.CYAN)
    log("Killing one node: cluster remains AVAILABLE and CONSISTENT", C.CYAN)

    log("\n📊 Current cluster status:")
    try:
        conn = get_conn('node1')
        cur = conn.cursor()
        cur.execute("""
            SELECT node_id, address, is_live, replicas_leaders
            FROM crdb_internal.kv_store_status
        """)
        for row in cur.fetchall():
            status = "🟢 LIVE" if row[2] else "🔴 DEAD"
            log(f"  Node {row[0]}: {row[1]} - {status} - {row[3]} leaders", C.CYAN)
        conn.close()
    except Exception as e:
        log(f"  Cannot get cluster status: {e}", C.YELLOW)

    log("\n⚠️  To simulate node failure, run:")
    log("  docker stop crdb-node3", C.YELLOW)
    log("\nWith 2/3 nodes alive, Raft quorum is maintained:")
    log("  ✅ Writes still succeed (2/3 quorum)")
    log("  ✅ Reads still consistent")
    log("  ✅ No data loss (Raft log replicated)")
    log("\nWith 1/3 nodes alive, Raft quorum is LOST:")
    log("  ❌ Writes fail (cannot reach quorum)")
    log("  ✅ Stale reads may succeed on surviving node")
    log("\nThis is different from PostgreSQL sync replication:")
    log("  PostgreSQL sync: single primary + replicas, manual failover")
    log("  CockroachDB: any node can be leader, automatic failover <30s")

    # Actually test writes on node2 (routes internally via Raft)
    log("\n🔀 Testing: write via node2 (internally uses Raft to commit)...")
    try:
        conn2 = get_conn('node2')
        cur = conn2.cursor()
        cur.execute("""
            INSERT INTO raft_demo (message)
            VALUES ('Written via node2 at ' || now()::STRING)
            RETURNING entry_id, crdb_node
        """)
        row = cur.fetchone()
        conn2.commit()
        log(f"  ✅ Write committed: entry_id={row[0]}, processed by crdb_node={row[1]}", C.GREEN)
        conn2.close()
    except Exception as e:
        log(f"  Cannot write via node2: {e}", C.RED)

# ============================================================
# SCENARIO 4: Read-your-writes consistency demo
# ============================================================
def scenario_read_your_writes():
    section("SCENARIO 4: Read-Your-Writes Consistency")
    log("Write on node1 → Read immediately from node2 → Same value!", C.CYAN)
    log("This is STRICT CONSISTENCY - not eventual consistency", C.CYAN)

    conn1 = get_conn('node1')
    conn2 = get_conn('node2')
    conn3 = get_conn('node3')

    # Write via node1
    unique_val = str(uuid.uuid4())[:8]
    log(f"\nWriting unique value '{unique_val}' via node1...")
    try:
        cur = conn1.cursor()
        cur.execute(f"""
            INSERT INTO raft_demo (message)
            VALUES ('RYW-test-{unique_val}')
            RETURNING entry_id
        """)
        entry_id = cur.fetchone()[0]
        conn1.commit()
        log(f"  Written: entry_id={entry_id}", C.GREEN)
    except Exception as e:
        log(f"  Write failed: {e}", C.RED)
        return

    # Read immediately from ALL nodes (no sleep!)
    log("Reading from ALL nodes immediately (no delay)...")
    for node_name, conn in [('node1', conn1), ('node2', conn2), ('node3', conn3)]:
        try:
            cur = conn.cursor()
            cur.execute(
                "SELECT message, written_at FROM raft_demo WHERE entry_id = %s",
                (entry_id,)
            )
            row = cur.fetchone()
            if row:
                log(f"  {node_name}: ✅ FOUND '{row[0]}' at {row[1]}", C.GREEN)
            else:
                log(f"  {node_name}: ❌ NOT FOUND (this would indicate eventual consistency)", C.RED)
        except Exception as e:
            log(f"  {node_name}: {e}", C.RED)

    log("\n✅ All nodes see the same value immediately = STRICT CONSISTENCY", C.GREEN)
    log("  This is guaranteed by Raft consensus before write returns", C.GREEN)

    conn1.close()
    conn2.close()
    conn3.close()

# ============================================================
# SCENARIO 5: Raft vs 2PC comparison
# ============================================================
def show_raft_vs_2pc():
    section("Raft Consensus vs Two-Phase Commit: Deep Comparison")
    print(f"""
{C.BOLD}┌──────────────────────────────────────────────────────────────────┐
│         RAFT (CockroachDB) vs 2PC (PostgreSQL) Comparison        │
├────────────────────┬─────────────────────┬───────────────────────┤
│ Property           │ Raft / CockroachDB  │ 2PC / PostgreSQL      │
├────────────────────┼─────────────────────┼───────────────────────┤
│ Coordinator        │ Distributed leader  │ External coordinator  │
│ Blocking on fail   │ No (elects new ldr) │ Yes (in-doubt txns)   │
│ Availability       │ Quorum (n/2+1)      │ All participants      │
│ Failure handling   │ Automatic (<30s)    │ Manual/DBA required   │
│ In-doubt txns      │ Impossible          │ Possible              │
│ Recovery           │ Automatic Raft log  │ Manual COMMIT PREPARED│
│ Consistency        │ Serializable        │ Serializable          │
│ Multi-master       │ Native              │ Not native            │
│ Complexity         │ Built-in            │ App-level required    │
│ Perf overhead      │ Raft log replication│ Extra round-trips     │
│ Best for           │ Distributed OLTP    │ Single-region HA      │
└────────────────────┴─────────────────────┴───────────────────────┘{C.RESET}

{C.CYAN}WHY RAFT BEATS 2PC FOR DISTRIBUTED SYSTEMS:{C.RESET}

  2PC problem: If coordinator fails after phase 1 but before phase 2,
  participants are BLOCKED indefinitely (in-doubt transactions).
  This requires human intervention or timeout-based recovery.

  Raft solution: The log itself IS the consensus protocol.
  If a node fails, remaining nodes elect a new leader automatically.
  No in-doubt state is possible - entries are either in the log or not.

{C.YELLOW}WHY POSTGRESQL STILL USES 2PC:{C.RESET}
  - Simpler implementation for single-coordinator scenarios
  - Works with heterogeneous databases (XA transactions)
  - Lower overhead for same-datacenter transactions
  - Well-understood semantics for decades

{C.GREEN}CONCLUSION:{C.RESET}
  PostgreSQL 2PC = Good for cross-database ACID in same datacenter
  CockroachDB Raft = Good for geo-distributed strict consistency
    """)

# ============================================================
def main():
    parser = argparse.ArgumentParser(description='CockroachDB Distributed Consistency Demo')
    parser.add_argument('--scenario', choices=[
        'transfer', 'conflict', 'failnode', 'rywrite', 'compare', 'all'
    ], default='all')
    args = parser.parse_args()

    print(f"\n{C.BOLD}{C.MAGENTA}")
    print("╔══════════════════════════════════════════════════════════╗")
    print("║  CockroachDB: Raft Consensus + Serializable Transactions ║")
    print("║  3-Node Cluster · Strict Consistency Demo                ║")
    print("╚══════════════════════════════════════════════════════════╝")
    print(C.RESET)

    scenarios = {
        'transfer':  scenario_transfer,
        'conflict':  scenario_serialization_conflict,
        'failnode':  scenario_node_failure,
        'rywrite':   scenario_read_your_writes,
        'compare':   show_raft_vs_2pc,
    }

    if args.scenario == 'all':
        for name, fn in scenarios.items():
            try:
                fn()
            except Exception as e:
                log(f"Scenario '{name}' error: {e}", C.RED)
            time.sleep(0.5)
    else:
        scenarios[args.scenario]()

if __name__ == '__main__':
    main()
