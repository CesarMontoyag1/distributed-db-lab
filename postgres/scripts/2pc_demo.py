#!/usr/bin/env python3
"""
============================================================
LAB: Two-Phase Commit (2PC) - PostgreSQL Distributed Transactions
============================================================
Scenario: E-commerce purchase
  - Node 1 (pg_node1): Debit customer account (banking)
  - Node 2 (pg_node2): Reserve inventory + create order (commerce)
  - Coordinator: Track global transaction state

This script demonstrates:
  1. Successful 2PC (happy path)
  2. 2PC with node failure during PREPARE phase
  3. 2PC with node failure between PREPARE and COMMIT
  4. Recovery of in-doubt transactions
============================================================
"""

import psycopg2
import psycopg2.extensions
import uuid
import time
import sys
import os
from datetime import datetime
from colorama import Fore, Back, Style, init
from tabulate import tabulate

init(autoreset=True)

# ─────────────────────────────────────────────
# Connection configs
# ─────────────────────────────────────────────
COORDINATOR_DSN = {
    "host": os.getenv("COORD_HOST", "localhost"),
    "port": int(os.getenv("COORD_PORT", 5432)),
    "dbname": "coordinator_db",
    "user": os.getenv("DB_USER", "admin"),
    "password": os.getenv("DB_PASS", "lab_password"),
    "connect_timeout": 5,
}
NODE1_DSN = {
    "host": os.getenv("NODE1_HOST", "localhost"),
    "port": int(os.getenv("NODE1_PORT", 5433)),
    "dbname": "node1_db",
    "user": os.getenv("DB_USER", "admin"),
    "password": os.getenv("DB_PASS", "lab_password"),
    "connect_timeout": 5,
}
NODE2_DSN = {
    "host": os.getenv("NODE2_HOST", "localhost"),
    "port": int(os.getenv("NODE2_PORT", 5434)),
    "dbname": "node2_db",
    "user": os.getenv("DB_USER", "admin"),
    "password": os.getenv("DB_PASS", "lab_password"),
    "connect_timeout": 5,
}


def banner(title, color=Fore.CYAN):
    width = 60
    print(f"\n{color}{'='*width}")
    print(f"  {title}")
    print(f"{'='*width}{Style.RESET_ALL}")


def step(msg, indent=0):
    prefix = "  " * indent
    print(f"{prefix}{Fore.YELLOW}▶ {msg}{Style.RESET_ALL}")


def ok(msg, indent=1):
    prefix = "  " * indent
    print(f"{prefix}{Fore.GREEN}✅ {msg}{Style.RESET_ALL}")


def err(msg, indent=1):
    prefix = "  " * indent
    print(f"{prefix}{Fore.RED}❌ {msg}{Style.RESET_ALL}")


def info(msg, indent=1):
    prefix = "  " * indent
    print(f"{prefix}{Fore.BLUE}ℹ  {msg}{Style.RESET_ALL}")


def get_conn(dsn, autocommit=False):
    conn = psycopg2.connect(**dsn)
    conn.autocommit = autocommit
    return conn


def get_balances():
    """Query current state across all nodes."""
    results = {}
    with get_conn(NODE1_DSN, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT account_number, balance
                FROM banking.accounts
                ORDER BY account_number
            """)
            results["accounts"] = cur.fetchall()

    with get_conn(NODE2_DSN, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT sku, stock_qty, reserved_qty, stock_qty - reserved_qty AS available
                FROM commerce.products
                ORDER BY sku
            """)
            results["inventory"] = cur.fetchall()

            cur.execute("""
                SELECT order_number, status, payment_status, total_amount
                FROM commerce.orders
                ORDER BY order_id DESC LIMIT 5
            """)
            results["orders"] = cur.fetchall()
    return results


def print_state(label="Current State"):
    state = get_balances()
    print(f"\n{Fore.MAGENTA}{'─'*60}")
    print(f"  📊 {label}")
    print(f"{'─'*60}{Style.RESET_ALL}")

    print(f"\n  {Fore.CYAN}[Node 1] Banking Accounts:{Style.RESET_ALL}")
    print(tabulate(
        state["accounts"],
        headers=["Account Number", "Balance"],
        tablefmt="simple",
        floatfmt=".2f",
        numalign="right"
    ))

    print(f"\n  {Fore.CYAN}[Node 2] Inventory:{Style.RESET_ALL}")
    print(tabulate(
        state["inventory"],
        headers=["SKU", "Stock", "Reserved", "Available"],
        tablefmt="simple",
        numalign="right"
    ))

    if state["orders"]:
        print(f"\n  {Fore.CYAN}[Node 2] Recent Orders:{Style.RESET_ALL}")
        print(tabulate(
            state["orders"],
            headers=["Order#", "Status", "Payment", "Total"],
            tablefmt="simple",
            floatfmt=".2f"
        ))


# ══════════════════════════════════════════════════════════════
# SCENARIO 1: Successful 2PC Transaction
# ══════════════════════════════════════════════════════════════

def scenario_1_happy_path():
    banner("SCENARIO 1: Successful 2PC - Buy Laptop (Happy Path)", Fore.GREEN)
    
    global_xid = f"2PC-{uuid.uuid4().hex[:12].upper()}"
    customer_id = 1      # Alice
    account_num = "ACC-001-ALICE-CHK"
    sku = "LAPTOP-PRO-15"
    quantity = 1
    amount = 1299.99

    info(f"Global Transaction ID: {global_xid}")
    info(f"Operation: Customer Alice buys 1 Laptop ({amount} USD)")
    print_state("BEFORE Transaction")

    coord_conn = node1_conn = node2_conn = None
    
    try:
        # ── Phase 0: Begin on all nodes ─────────────────────
        step("PHASE 0: Open connections to all nodes")
        coord_conn = get_conn(COORDINATOR_DSN, autocommit=True)
        node1_conn = get_conn(NODE1_DSN, autocommit=False)
        node2_conn = get_conn(NODE2_DSN, autocommit=False)

        # Register on coordinator
        with coord_conn.cursor() as cur:
            cur.execute(
                "SELECT txn_mgr.begin_distributed_txn(%s, %s)",
                (global_xid, '["pg_node1", "pg_node2"]')
            )
        ok(f"Coordinator registered transaction {global_xid}")

        # ── Phase 0: Execute work on participants ────────────
        step("PHASE 0: Execute operations on participants")

        # Node 1: Debit account
        with node1_conn.cursor() as cur:
            cur.execute(
                "SELECT banking.debit_account(%s, %s, %s, %s)",
                (account_num, amount, global_xid, f"Purchase {sku}")
            )
            result = cur.fetchone()[0]
        ok(f"Node 1 (banking): Debit applied - balance_after=${result['balance_after']:.2f}", 2)

        # Node 2: Reserve inventory
        with node2_conn.cursor() as cur:
            cur.execute(
                "SELECT commerce.reserve_inventory(%s, %s, %s)",
                (sku, quantity, global_xid)
            )
            inv_result = cur.fetchone()[0]

            cur.execute(
                "SELECT commerce.create_order(%s, %s, %s, %s)",
                (customer_id, sku, quantity, global_xid)
            )
            order_result = cur.fetchone()[0]
        ok(f"Node 2 (commerce): Inventory reserved, Order {order_result['order_number']} created", 2)

        # ── PHASE 1: PREPARE ────────────────────────────────
        step("PHASE 1: PREPARE - sending PREPARE TRANSACTION to all participants")
        
        gid_node1 = f"{global_xid}-NODE1"
        gid_node2 = f"{global_xid}-NODE2"

        node1_conn.tpc_prepare() if hasattr(node1_conn, 'tpc_prepare') else None
        
        # Use PostgreSQL native PREPARE TRANSACTION
        node1_conn.set_isolation_level(psycopg2.extensions.ISOLATION_LEVEL_READ_COMMITTED)
        with node1_conn.cursor() as cur:
            cur.execute(f"PREPARE TRANSACTION '{gid_node1}'")
        node1_conn.autocommit = True  # Unlock the connection after PREPARE
        ok(f"Node 1: PREPARED - GID={gid_node1}", 2)

        with node2_conn.cursor() as cur:
            cur.execute(f"PREPARE TRANSACTION '{gid_node2}'")
        node2_conn.autocommit = True
        ok(f"Node 2: PREPARED - GID={gid_node2}", 2)

        # Update coordinator
        with coord_conn.cursor() as cur:
            cur.execute(
                "SELECT txn_mgr.update_txn_status(%s, 'PREPARED')",
                (global_xid,)
            )
        ok(f"Coordinator: All participants PREPARED ✓")

        # ── PHASE 2: COMMIT ─────────────────────────────────
        step("PHASE 2: COMMIT - sending COMMIT PREPARED to all participants")
        time.sleep(0.1)  # Simulate decision latency

        with node1_conn.cursor() as cur:
            cur.execute(f"COMMIT PREPARED '{gid_node1}'")
        ok(f"Node 1: COMMITTED ✓", 2)

        with node2_conn.cursor() as cur:
            cur.execute(f"COMMIT PREPARED '{gid_node2}'")
        ok(f"Node 2: COMMITTED ✓", 2)

        # Final coordinator update
        with coord_conn.cursor() as cur:
            cur.execute(
                "SELECT txn_mgr.update_txn_status(%s, 'COMMITTED')",
                (global_xid,)
            )
        ok(f"✅ DISTRIBUTED TRANSACTION COMMITTED SUCCESSFULLY!")
        ok(f"   Global XID: {global_xid}")

    except Exception as e:
        err(f"Transaction FAILED: {e}")
        # Emergency rollback
        for gid, conn in [(gid_node1 if 'gid_node1' in dir() else None, node1_conn),
                          (gid_node2 if 'gid_node2' in dir() else None, node2_conn)]:
            if conn and gid:
                try:
                    with conn.cursor() as cur:
                        cur.execute(f"ROLLBACK PREPARED '{gid}'")
                    err(f"ROLLED BACK: {gid}")
                except:
                    pass
            elif conn:
                try:
                    conn.rollback()
                except:
                    pass
        if coord_conn:
            with coord_conn.cursor() as cur:
                cur.execute(
                    "SELECT txn_mgr.update_txn_status(%s, 'ABORTED', %s)",
                    (global_xid, str(e))
                )
    finally:
        for conn in [node1_conn, node2_conn, coord_conn]:
            if conn:
                try: conn.close()
                except: pass

    print_state("AFTER Transaction")


# ══════════════════════════════════════════════════════════════
# SCENARIO 2: 2PC with Participant Failure After PREPARE
# Demonstrates the "in-doubt" problem
# ══════════════════════════════════════════════════════════════

def scenario_2_failure_after_prepare():
    banner("SCENARIO 2: Node Failure After PREPARE (In-Doubt Transaction)", Fore.RED)
    
    global_xid = f"2PC-FAIL-{uuid.uuid4().hex[:8].upper()}"
    account_num = "ACC-003-BOB-CHK"
    sku = "PHONE-X-12"
    quantity = 1
    amount = 899.99

    info(f"Simulating: Node 2 crashes AFTER prepare but BEFORE commit")
    info(f"This demonstrates the 2PC 'in-doubt' window")
    print_state("BEFORE Failure Scenario")

    coord_conn = node1_conn = node2_conn = None
    gid_node1 = f"{global_xid}-NODE1"
    gid_node2 = f"{global_xid}-NODE2"

    try:
        coord_conn = get_conn(COORDINATOR_DSN, autocommit=True)
        node1_conn = get_conn(NODE1_DSN, autocommit=False)
        node2_conn = get_conn(NODE2_DSN, autocommit=False)

        with coord_conn.cursor() as cur:
            cur.execute("SELECT txn_mgr.begin_distributed_txn(%s)", (global_xid,))

        # Execute work
        with node1_conn.cursor() as cur:
            cur.execute("SELECT banking.debit_account(%s, %s, %s, %s)",
                       (account_num, amount, global_xid, f"Purchase {sku}"))
        ok("Node 1: Debit applied (uncommitted)")

        with node2_conn.cursor() as cur:
            cur.execute("SELECT commerce.reserve_inventory(%s, %s, %s)",
                       (sku, quantity, global_xid))
            cur.execute("SELECT commerce.create_order(%s, %s, %s, %s)",
                       (2, sku, quantity, global_xid))
        ok("Node 2: Inventory reserved (uncommitted)")

        # PREPARE both nodes
        step("PHASE 1: PREPARE both participants")
        with node1_conn.cursor() as cur:
            cur.execute(f"PREPARE TRANSACTION '{gid_node1}'")
        node1_conn.autocommit = True
        ok(f"Node 1 PREPARED: {gid_node1}", 2)

        with node2_conn.cursor() as cur:
            cur.execute(f"PREPARE TRANSACTION '{gid_node2}'")
        node2_conn.autocommit = True
        ok(f"Node 2 PREPARED: {gid_node2}", 2)

        # ⚡ SIMULATE CRASH: Close node2 connection abruptly
        step("⚡ SIMULATING: Node 2 crashes / network partition!")
        node2_conn.close()
        node2_conn = None
        time.sleep(1)

        step("PHASE 2: Coordinator sends COMMIT but Node 2 is DOWN!")
        
        # Node 1 commits successfully
        with node1_conn.cursor() as cur:
            cur.execute(f"COMMIT PREPARED '{gid_node1}'")
        ok(f"Node 1: COMMITTED ✓", 2)

        # Node 2 cannot be reached
        try:
            node2_conn_retry = get_conn(NODE2_DSN, autocommit=True)
            with node2_conn_retry.cursor() as cur:
                cur.execute(f"COMMIT PREPARED '{gid_node2}'")
            ok(f"Node 2: COMMITTED ✓ (recovered)", 2)
            # If node2 is up (didn't crash in our simulation), commit worked
            with coord_conn.cursor() as cur:
                cur.execute("SELECT txn_mgr.update_txn_status(%s, 'COMMITTED')", (global_xid,))
        except Exception as e2:
            err(f"Node 2 unreachable: {e2}")
            err("⚠️  TRANSACTION IS IN 'UNCERTAIN' STATE!")
            info("  Node 1: COMMITTED")
            info("  Node 2: PREPARED (in-doubt) - will commit when node recovers")
            
            with coord_conn.cursor() as cur:
                cur.execute(
                    "SELECT txn_mgr.update_txn_status(%s, 'UNCERTAIN', %s)",
                    (global_xid, f"Node2 unreachable after commit: {e2}")
                )
            
            # Show the pg_prepared_xacts on node1
            info("Checking pg_prepared_xacts (in-doubt transactions on nodes):")
            
    except Exception as e:
        err(f"Error: {e}")
    finally:
        for conn in [node1_conn, node2_conn, coord_conn]:
            if conn:
                try: conn.close()
                except: pass


# ══════════════════════════════════════════════════════════════
# SCENARIO 3: Rollback on Insufficient Funds
# ══════════════════════════════════════════════════════════════

def scenario_3_insufficient_funds():
    banner("SCENARIO 3: 2PC Abort - Insufficient Funds", Fore.YELLOW)
    
    global_xid = f"2PC-ABORT-{uuid.uuid4().hex[:8].upper()}"
    account_num = "ACC-006-DAVID-CHK"  # David has only $5000
    sku = "LAPTOP-PRO-15"
    quantity = 10  # $12,999.90 - more than David has
    amount = 12999.90

    info(f"Attempting: Buy 10 laptops for ${amount:.2f}")
    info(f"David's balance: ~$5,000 (WILL FAIL)")

    coord_conn = node1_conn = node2_conn = None

    try:
        coord_conn = get_conn(COORDINATOR_DSN, autocommit=True)
        node1_conn = get_conn(NODE1_DSN, autocommit=False)
        node2_conn = get_conn(NODE2_DSN, autocommit=False)

        with coord_conn.cursor() as cur:
            cur.execute("SELECT txn_mgr.begin_distributed_txn(%s)", (global_xid,))

        # Try to debit - will FAIL
        with node1_conn.cursor() as cur:
            cur.execute("SELECT banking.debit_account(%s, %s, %s, %s)",
                       (account_num, amount, global_xid, f"Purchase {sku}"))
        ok("This should not print!")

    except Exception as e:
        err(f"Node 1 REJECTED: {e}")
        step("ABORT: Rolling back all participants (nothing to rollback since not prepared)")

        if node1_conn:
            node1_conn.rollback()
        if node2_conn:
            node2_conn.rollback()

        with coord_conn.cursor() as cur:
            cur.execute(
                "SELECT txn_mgr.update_txn_status(%s, 'ABORTED', %s)",
                (global_xid, "Insufficient funds on Node 1")
            )
        ok("✅ Transaction cleanly ABORTED - no data changed")
        info("This is 2PC's ATOMICITY guarantee: all-or-nothing")

    finally:
        for conn in [node1_conn, node2_conn, coord_conn]:
            if conn:
                try: conn.close()
                except: pass

    print_state("AFTER Abort (balances unchanged)")


# ══════════════════════════════════════════════════════════════
# SCENARIO 4: Show Transaction Log on Coordinator
# ══════════════════════════════════════════════════════════════

def scenario_4_show_coordinator_log():
    banner("SCENARIO 4: Coordinator Transaction Log", Fore.CYAN)

    with get_conn(COORDINATOR_DSN, autocommit=True) as conn:
        with conn.cursor() as cur:
            # Summary
            cur.execute("SELECT * FROM txn_mgr.transaction_summary ORDER BY status")
            rows = cur.fetchall()
            print(f"\n  {Fore.CYAN}Transaction Summary:{Style.RESET_ALL}")
            print(tabulate(rows, headers=["Status", "Count", "Avg Duration(s)", "Latest"],
                          tablefmt="simple", floatfmt=".3f"))

            # Detailed log
            cur.execute("""
                SELECT
                    SUBSTR(global_xid, 1, 20) as xid,
                    status,
                    SUBSTR(participants::text, 1, 30) as participants,
                    ROUND(EXTRACT(EPOCH FROM (COALESCE(completed_at, NOW()) - started_at))::numeric, 3) as duration_s,
                    LEFT(COALESCE(error_msg, ''), 40) as error
                FROM txn_mgr.distributed_transactions
                ORDER BY started_at DESC
                LIMIT 10
            """)
            rows = cur.fetchall()
            print(f"\n  {Fore.CYAN}Recent Distributed Transactions:{Style.RESET_ALL}")
            print(tabulate(rows,
                          headers=["Global XID", "Status", "Participants", "Duration(s)", "Error"],
                          tablefmt="simple"))

            # Check for any in-doubt
            cur.execute("SELECT * FROM txn_mgr.recover_uncertain_transactions()")
            uncertain = cur.fetchall()
            if uncertain:
                print(f"\n  {Fore.RED}⚠️  Uncertain/In-Doubt Transactions:{Style.RESET_ALL}")
                print(tabulate(uncertain, headers=["Global XID", "Recommended Action"],
                              tablefmt="simple"))
            else:
                ok("No uncertain transactions - all resolved ✓")


# ══════════════════════════════════════════════════════════════
# MAIN
# ══════════════════════════════════════════════════════════════

def main():
    banner("PostgreSQL 2PC Distributed Transactions Laboratory", Fore.MAGENTA)
    print(f"""
  Architecture:
  ┌─────────────────────────────────────────────┐
  │          COORDINATOR (pg_coordinator)       │
  │     Transaction Manager + Global Log        │
  └──────────────┬──────────────────────────────┘
                 │ 2PC Protocol
        ┌────────┴────────┐
        ▼                 ▼
  ┌──────────┐      ┌──────────┐
  │  NODE 1  │      │  NODE 2  │
  │ Banking  │      │ Commerce │
  │ Accounts │      │ Orders + │
  │ Shard    │      │ Inventory│
  └──────────┘      └──────────┘
  
  Two-Phase Commit Protocol:
  Phase 1 - PREPARE: All nodes vote YES/NO
  Phase 2 - COMMIT/ABORT: Coordinator decides
    """)

    scenarios = {
        "1": ("Happy Path - Successful 2PC", scenario_1_happy_path),
        "2": ("Failure After Prepare (In-Doubt)", scenario_2_failure_after_prepare),
        "3": ("Abort - Insufficient Funds", scenario_3_insufficient_funds),
        "4": ("View Coordinator Transaction Log", scenario_4_show_coordinator_log),
        "all": ("Run All Scenarios", None),
    }

    if len(sys.argv) > 1:
        choice = sys.argv[1]
    else:
        print("\n  Available Scenarios:")
        for k, (desc, _) in scenarios.items():
            print(f"    [{k}] {desc}")
        print("\n  Usage: python 2pc_demo.py [1|2|3|4|all]")
        choice = input("\n  Select scenario: ").strip() or "all"

    if choice == "all":
        scenario_1_happy_path()
        time.sleep(1)
        scenario_3_insufficient_funds()
        time.sleep(1)
        scenario_2_failure_after_prepare()
        time.sleep(1)
        scenario_4_show_coordinator_log()
    elif choice in scenarios and scenarios[choice][1]:
        scenarios[choice][1]()
    else:
        print(f"Unknown scenario: {choice}")


if __name__ == "__main__":
    main()
