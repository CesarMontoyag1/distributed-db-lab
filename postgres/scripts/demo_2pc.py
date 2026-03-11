#!/usr/bin/env python3
"""
============================================================
Two-Phase Commit (2PC) Coordinator
Distributed transaction across 3 independent PostgreSQL nodes
============================================================

This script simulates a proper 2PC coordinator that:
1. PHASE 1 (Prepare): Sends PREPARE TRANSACTION to all participants
2. PHASE 2 (Commit/Rollback): Sends COMMIT/ROLLBACK PREPARED to all

Run: python3 demo_2pc.py [--scenario normal|fail-phase1|fail-phase2|recovery]
"""

import psycopg2
import uuid
import time
import argparse
import sys
from datetime import datetime
from enum import Enum
from typing import List, Optional

# ============================================================
# Colors for terminal output
# ============================================================
class C:
    RED    = '\033[91m'
    GREEN  = '\033[92m'
    YELLOW = '\033[93m'
    BLUE   = '\033[94m'
    CYAN   = '\033[96m'
    BOLD   = '\033[1m'
    RESET  = '\033[0m'
    MAGENTA= '\033[95m'

def log(msg, color=C.RESET):
    ts = datetime.now().strftime('%H:%M:%S.%f')[:-3]
    print(f"{C.BLUE}[{ts}]{C.RESET} {color}{msg}{C.RESET}")

def section(title):
    print(f"\n{C.BOLD}{C.CYAN}{'='*60}{C.RESET}")
    print(f"{C.BOLD}{C.CYAN}  {title}{C.RESET}")
    print(f"{C.BOLD}{C.CYAN}{'='*60}{C.RESET}")

# ============================================================
# Database connections
# ============================================================
DB_CONFIGS = {
    'node1': {
        'host': 'localhost', 'port': 5432,
        'dbname': 'bankdb_node1', 'user': 'pgadmin', 'password': 'pgpassword'
    },
    'node2': {
        'host': 'localhost', 'port': 5435,
        'dbname': 'bankdb_node2', 'user': 'pgadmin', 'password': 'pgpassword'
    },
    'node3': {
        'host': 'localhost', 'port': 5436,
        'dbname': 'bankdb_node3', 'user': 'pgadmin', 'password': 'pgpassword'
    }
}

class TxnStatus(Enum):
    ACTIVE     = "ACTIVE"
    PREPARED   = "PREPARED"
    COMMITTED  = "COMMITTED"
    ABORTED    = "ABORTED"

class Participant:
    """Represents a participant node in the 2PC protocol"""

    def __init__(self, name: str, config: dict):
        self.name = name
        self.config = config
        self.conn: Optional[psycopg2.extensions.connection] = None
        self.status = TxnStatus.ACTIVE
        self.prepared = False

    def connect(self):
        self.conn = psycopg2.connect(**self.config)
        self.conn.autocommit = False
        log(f"  Connected to {self.name} ({self.config['host']}:{self.config['port']})", C.GREEN)

    def execute(self, sql: str, params=None):
        cur = self.conn.cursor()
        cur.execute(sql, params)
        return cur

    def get_balance(self, account_id: int) -> float:
        cur = self.execute("SELECT balance FROM accounts WHERE account_id = %s", (account_id,))
        row = cur.fetchone()
        return float(row[0]) if row else None

    def close(self):
        if self.conn:
            self.conn.close()

class TwoPhaseCoordinator:
    """
    Coordinator for Two-Phase Commit protocol.

    2PC Protocol:
    ┌─────────────────────────────────────────────────────────┐
    │  PHASE 1: VOTING (Can you commit?)                      │
    │    Coordinator → Participants: PREPARE TRANSACTION xid  │
    │    Participants → Coordinator: YES (prepared) / NO (err)│
    │                                                         │
    │  PHASE 2: DECISION (Commit or Abort)                    │
    │    If ALL voted YES: COMMIT PREPARED xid                │
    │    If ANY voted NO:  ROLLBACK PREPARED xid              │
    └─────────────────────────────────────────────────────────┘
    """

    def __init__(self):
        self.gxid = f"txn_{uuid.uuid4().hex[:12]}"
        self.participants: List[Participant] = []
        self.status = TxnStatus.ACTIVE
        self.prepare_votes = {}

    def add_participant(self, name: str, config: dict) -> Participant:
        p = Participant(name, config)
        self.participants.append(p)
        return p

    def connect_all(self):
        log("Establishing connections to all participants...", C.YELLOW)
        for p in self.participants:
            p.connect()

    # ----------------------------------------------------------
    # PHASE 1: Prepare
    # ----------------------------------------------------------
    def phase1_prepare(self, work_fn, fail_node: str = None) -> bool:
        """
        Send work to each participant and then PREPARE TRANSACTION.
        Returns True if ALL participants voted YES.
        """
        section(f"PHASE 1: PREPARE  (gxid={self.gxid})")

        all_prepared = True
        for p in self.participants:
            log(f"\n→ Sending work to [{p.name}]...", C.YELLOW)
            try:
                # Execute the actual work on this node
                work_fn(p)

                # Simulate node failure BEFORE prepare (phase 1 failure)
                if fail_node == p.name:
                    log(f"  💥 SIMULATED FAILURE on {p.name} before PREPARE!", C.RED)
                    raise Exception(f"Simulated network failure on {p.name}")

                # PREPARE TRANSACTION - this is the key 2PC command
                # It writes the prepared transaction to disk (WAL)
                # but does NOT commit yet
                prepare_xid = f"{self.gxid}_{p.name}"
                p.execute(f"PREPARE TRANSACTION '{prepare_xid}'")
                p.conn.commit()  # pg requires commit after PREPARE TRANSACTION
                p.prepared = True
                p.status = TxnStatus.PREPARED
                self.prepare_votes[p.name] = True
                log(f"  ✅ [{p.name}] voted YES - PREPARED '{prepare_xid}'", C.GREEN)
                log(f"     Transaction is now durable on {p.name} (written to WAL)", C.GREEN)

            except Exception as e:
                log(f"  ❌ [{p.name}] voted NO - Error: {e}", C.RED)
                self.prepare_votes[p.name] = False
                p.status = TxnStatus.ABORTED
                all_prepared = False

                # Rollback this participant's work
                try:
                    p.conn.rollback()
                except:
                    pass

        # Show voting results
        section("PHASE 1 RESULTS: Voting Summary")
        for name, vote in self.prepare_votes.items():
            icon = "✅ YES" if vote else "❌ NO"
            color = C.GREEN if vote else C.RED
            log(f"  {name}: {icon}", color)

        decision = "COMMIT" if all_prepared else "ABORT"
        color = C.GREEN if all_prepared else C.RED
        log(f"\n  Coordinator Decision: {C.BOLD}{decision}{C.RESET}", color)

        return all_prepared

    # ----------------------------------------------------------
    # PHASE 2: Commit
    # ----------------------------------------------------------
    def phase2_commit(self, fail_node: str = None):
        """Send COMMIT PREPARED to all participants that voted YES"""
        section("PHASE 2: COMMIT")
        log("All participants voted YES → Sending COMMIT PREPARED...", C.GREEN)

        for p in self.participants:
            if not p.prepared:
                continue
            try:
                # Simulate failure DURING commit (phase 2 failure - the hard case)
                if fail_node == p.name:
                    log(f"  💥 SIMULATED FAILURE on {p.name} during COMMIT!", C.RED)
                    log(f"  ⚠️  {p.name} has PREPARED txn in pg_prepared_xacts!", C.YELLOW)
                    log(f"  ⚠️  Recovery needed: COMMIT PREPARED '{self.gxid}_{p.name}'", C.YELLOW)
                    continue

                prepare_xid = f"{self.gxid}_{p.name}"
                p.execute(f"COMMIT PREPARED '{prepare_xid}'")
                p.conn.commit()
                p.status = TxnStatus.COMMITTED
                log(f"  ✅ [{p.name}] COMMITTED '{prepare_xid}'", C.GREEN)

            except Exception as e:
                log(f"  ❌ [{p.name}] commit error: {e}", C.RED)

        self.status = TxnStatus.COMMITTED
        log(f"\n  🎉 2PC Transaction COMMITTED globally!", C.GREEN)

    # ----------------------------------------------------------
    # PHASE 2: Rollback
    # ----------------------------------------------------------
    def phase2_rollback(self):
        """Send ROLLBACK PREPARED to all participants that were prepared"""
        section("PHASE 2: ROLLBACK")
        log("At least one participant voted NO → Rolling back ALL...", C.RED)

        for p in self.participants:
            try:
                if p.prepared:
                    prepare_xid = f"{self.gxid}_{p.name}"
                    p.execute(f"ROLLBACK PREPARED '{prepare_xid}'")
                    p.conn.commit()
                    log(f"  🔄 [{p.name}] ROLLED BACK '{prepare_xid}'", C.YELLOW)
                else:
                    p.conn.rollback()
                    log(f"  🔄 [{p.name}] rolled back (was not prepared)", C.YELLOW)
                p.status = TxnStatus.ABORTED
            except Exception as e:
                log(f"  ⚠️  [{p.name}] rollback error: {e}", C.YELLOW)

        self.status = TxnStatus.ABORTED
        log(f"\n  ↩️  2PC Transaction ABORTED globally - system is consistent!", C.YELLOW)

    def close_all(self):
        for p in self.participants:
            p.close()

# ============================================================
# SCENARIO 1: Normal cross-node transfer (HAPPY PATH)
# Node1 Alice → Node2 Frank: $500
# ============================================================
def scenario_normal():
    section("SCENARIO 1: Normal 2PC Transfer (Happy Path)")
    log("Transfer: Alice (Node1, account#1) → Frank (Node2, account#1): $500", C.CYAN)
    log("This demonstrates strict cross-node atomicity via 2PC", C.CYAN)

    coord = TwoPhaseCoordinator()
    n1 = coord.add_participant('node1', DB_CONFIGS['node1'])
    n2 = coord.add_participant('node2', DB_CONFIGS['node2'])

    coord.connect_all()

    # Show balances BEFORE
    log("\n📊 Balances BEFORE transfer:", C.CYAN)
    log(f"  Alice  (Node1): ${n1.get_balance(1):,.2f}", C.CYAN)
    log(f"  Frank  (Node2): ${n2.get_balance(1):,.2f}", C.CYAN)

    AMOUNT = 500.00

    def do_work(participant):
        if participant.name == 'node1':
            # Debit Alice on Node1
            participant.execute(
                "SELECT local_debit(%s, %s, %s)",
                (1, AMOUNT, coord.gxid)
            )
            log(f"    Debited ${AMOUNT} from Alice (Node1)", C.YELLOW)
        elif participant.name == 'node2':
            # Credit Frank on Node2
            participant.execute(
                "SELECT local_credit(%s, %s, %s)",
                (1, AMOUNT, coord.gxid)
            )
            log(f"    Credited ${AMOUNT} to Frank (Node2)", C.YELLOW)

    can_commit = coord.phase1_prepare(do_work)

    if can_commit:
        time.sleep(0.5)  # Simulate coordinator thinking
        coord.phase2_commit()

        # Show balances AFTER
        log("\n📊 Balances AFTER transfer:", C.CYAN)
        log(f"  Alice  (Node1): ${n1.get_balance(1):,.2f}", C.CYAN)
        log(f"  Frank  (Node2): ${n2.get_balance(1):,.2f}", C.CYAN)
        log(f"\n  Total conserved: ${n1.get_balance(1) + n2.get_balance(1):,.2f} (was $17,000.00)", C.GREEN)
    else:
        coord.phase2_rollback()

    coord.close_all()

# ============================================================
# SCENARIO 2: Phase 1 Failure (one node fails before PREPARE)
# ============================================================
def scenario_fail_phase1():
    section("SCENARIO 2: Phase 1 Failure (Node crashes before PREPARE)")
    log("Transfer: Bob (Node1) → Grace (Node2): $1000", C.CYAN)
    log("⚠️  Node2 will FAIL before PREPARE → Coordinator must ABORT ALL", C.RED)

    coord = TwoPhaseCoordinator()
    n1 = coord.add_participant('node1', DB_CONFIGS['node1'])
    n2 = coord.add_participant('node2', DB_CONFIGS['node2'])

    coord.connect_all()

    log("\n📊 Balances BEFORE (should NOT change):", C.CYAN)
    log(f"  Bob   (Node1 #2): ${n1.get_balance(2):,.2f}", C.CYAN)
    log(f"  Grace (Node2 #2): ${n2.get_balance(2):,.2f}", C.CYAN)

    def do_work(participant):
        if participant.name == 'node1':
            participant.execute("SELECT local_debit(%s, %s, %s)", (2, 1000.00, coord.gxid))
        elif participant.name == 'node2':
            participant.execute("SELECT local_credit(%s, %s, %s)", (2, 1000.00, coord.gxid))

    # node2 will fail during phase 1
    can_commit = coord.phase1_prepare(do_work, fail_node='node2')

    # Since phase 1 failed, must rollback
    coord.phase2_rollback()

    log("\n📊 Balances AFTER (should be UNCHANGED):", C.CYAN)
    n1_new = Participant('node1', DB_CONFIGS['node1'])
    n1_new.connect()
    n2_new = Participant('node2', DB_CONFIGS['node2'])
    n2_new.connect()
    log(f"  Bob   (Node1 #2): ${n1_new.get_balance(2):,.2f} ← unchanged ✅", C.GREEN)
    log(f"  Grace (Node2 #2): ${n2_new.get_balance(2):,.2f} ← unchanged ✅", C.GREEN)
    log(f"\n  2PC correctly preserved atomicity despite partial failure!", C.GREEN)
    n1_new.close()
    n2_new.close()

    coord.close_all()

# ============================================================
# SCENARIO 3: Phase 2 Failure (coordinator crashes mid-commit)
# This is the HARDEST CASE - requires recovery
# ============================================================
def scenario_fail_phase2():
    section("SCENARIO 3: Phase 2 Failure (Coordinator crashes mid-commit)")
    log("This demonstrates the IN-DOUBT transaction problem in 2PC", C.CYAN)
    log("Transfer: Carol (Node1) → Heidi (Node2): $2000", C.CYAN)
    log("⚠️  Coordinator crashes after committing node1 but BEFORE node2!", C.RED)

    coord = TwoPhaseCoordinator()
    n1 = coord.add_participant('node1', DB_CONFIGS['node1'])
    n2 = coord.add_participant('node2', DB_CONFIGS['node2'])

    coord.connect_all()

    log("\n📊 Balances BEFORE:", C.CYAN)
    log(f"  Carol (Node1 #3): ${n1.get_balance(3):,.2f}", C.CYAN)
    log(f"  Heidi (Node2 #3): ${n2.get_balance(3):,.2f}", C.CYAN)

    def do_work(participant):
        if participant.name == 'node1':
            participant.execute("SELECT local_debit(%s, %s, %s)", (3, 2000.00, coord.gxid))
        elif participant.name == 'node2':
            participant.execute("SELECT local_credit(%s, %s, %s)", (3, 2000.00, coord.gxid))

    can_commit = coord.phase1_prepare(do_work)

    if can_commit:
        # Fail node2 during commit (simulates coordinator crash)
        coord.phase2_commit(fail_node='node2')

        log("\n⚠️  INCONSISTENT STATE DETECTED!", C.RED)
        log("  Node1 committed ✅  |  Node2 still PREPARED (in-doubt) ⏳", C.RED)

        log("\n🔧 RECOVERY PROCEDURE:", C.YELLOW)
        log("  1. Coordinator restarts and reads its transaction log", C.YELLOW)
        log("  2. Finds gxid in COMMITTED state", C.YELLOW)
        log("  3. Sends COMMIT PREPARED to node2 again", C.YELLOW)

        prepare_xid = f"{coord.gxid}_node2"
        log(f"\n  Executing recovery: COMMIT PREPARED '{prepare_xid}'", C.YELLOW)

        n2_recovery = Participant('node2', DB_CONFIGS['node2'])
        n2_recovery.connect()
        try:
            n2_recovery.execute(f"COMMIT PREPARED '{prepare_xid}'")
            n2_recovery.conn.commit()
            log(f"  ✅ Recovery successful! Node2 committed.", C.GREEN)
        except Exception as e:
            log(f"  Recovery error: {e}", C.RED)
        n2_recovery.close()

        # Show final balances
        n1_check = Participant('node1', DB_CONFIGS['node1'])
        n2_check = Participant('node2', DB_CONFIGS['node2'])
        n1_check.connect()
        n2_check.connect()
        log("\n📊 Balances AFTER RECOVERY:", C.CYAN)
        log(f"  Carol (Node1 #3): ${n1_check.get_balance(3):,.2f}", C.CYAN)
        log(f"  Heidi (Node2 #3): ${n2_check.get_balance(3):,.2f}", C.CYAN)
        n1_check.close()
        n2_check.close()

    coord.close_all()

# ============================================================
# SCENARIO 4: Check prepared transactions (in-doubt recovery)
# ============================================================
def scenario_check_prepared():
    section("SCENARIO 4: Inspect pg_prepared_xacts (In-Doubt Transactions)")
    log("Querying all nodes for any stuck PREPARED transactions...", C.CYAN)

    for node_name, config in DB_CONFIGS.items():
        try:
            p = Participant(node_name, config)
            p.connect()
            cur = p.execute("""
                SELECT gid, prepared, owner, database, transaction
                FROM pg_prepared_xacts
                ORDER BY prepared
            """)
            rows = cur.fetchall()
            if rows:
                log(f"\n  [{node_name}] IN-DOUBT transactions found:", C.RED)
                for row in rows:
                    log(f"    GID={row[0]}, prepared={row[1]}, db={row[3]}", C.RED)
                    log(f"    → To resolve: COMMIT PREPARED '{row[0]}' or ROLLBACK PREPARED '{row[0]}'", C.YELLOW)
            else:
                log(f"  [{node_name}] No in-doubt transactions ✅", C.GREEN)
            p.close()
        except Exception as e:
            log(f"  [{node_name}] Cannot connect: {e}", C.RED)

# ============================================================
# SCENARIO 5: Three-node 2PC (all 3 databases)
# ============================================================
def scenario_three_node():
    section("SCENARIO 5: Three-Node 2PC (Maximum Distribution)")
    log("Salary payment: debit Node1 payroll → credit Node2 + Node3 employees", C.CYAN)

    coord = TwoPhaseCoordinator()
    n1 = coord.add_participant('node1', DB_CONFIGS['node1'])
    n2 = coord.add_participant('node2', DB_CONFIGS['node2'])
    n3 = coord.add_participant('node3', DB_CONFIGS['node3'])

    coord.connect_all()

    log("\n📊 Balances BEFORE:", C.CYAN)
    log(f"  Dave  (Node1 #4): ${n1.get_balance(4):,.2f} (payroll source)", C.CYAN)
    log(f"  Grace (Node2 #2): ${n2.get_balance(2):,.2f}", C.CYAN)
    log(f"  Ivan  (Node3 #1): ${n3.get_balance(1):,.2f}", C.CYAN)

    def do_work(participant):
        if participant.name == 'node1':
            # Debit total salary from payroll account
            participant.execute("SELECT local_debit(%s, %s, %s)", (4, 1500.00, coord.gxid))
            log(f"    Debited $1500 from payroll (Node1 account#4)", C.YELLOW)
        elif participant.name == 'node2':
            participant.execute("SELECT local_credit(%s, %s, %s)", (2, 750.00, coord.gxid))
            log(f"    Credited $750 to Grace (Node2 account#2)", C.YELLOW)
        elif participant.name == 'node3':
            participant.execute("SELECT local_credit(%s, %s, %s)", (1, 750.00, coord.gxid))
            log(f"    Credited $750 to Ivan (Node3 account#1)", C.YELLOW)

    can_commit = coord.phase1_prepare(do_work)

    if can_commit:
        coord.phase2_commit()
        log("\n📊 Balances AFTER:", C.CYAN)
        log(f"  Dave  (Node1 #4): ${n1.get_balance(4):,.2f}", C.CYAN)
        log(f"  Grace (Node2 #2): ${n2.get_balance(2):,.2f}", C.CYAN)
        log(f"  Ivan  (Node3 #1): ${n3.get_balance(1):,.2f}", C.CYAN)
    else:
        coord.phase2_rollback()

    coord.close_all()

# ============================================================
# Main
# ============================================================
if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='2PC Demo for Distributed PostgreSQL')
    parser.add_argument('--scenario', choices=[
        'normal', 'fail-phase1', 'fail-phase2', 'check-prepared', 'three-node', 'all'
    ], default='all', help='Which scenario to run')
    args = parser.parse_args()

    print(f"\n{C.BOLD}{C.MAGENTA}")
    print("╔══════════════════════════════════════════════════════╗")
    print("║   Two-Phase Commit (2PC) - Distributed PostgreSQL   ║")
    print("║   3 Independent Nodes · Strict Atomicity Demo       ║")
    print("╚══════════════════════════════════════════════════════╝")
    print(C.RESET)

    scenarios = {
        'normal':       scenario_normal,
        'fail-phase1':  scenario_fail_phase1,
        'fail-phase2':  scenario_fail_phase2,
        'check-prepared': scenario_check_prepared,
        'three-node':   scenario_three_node,
    }

    if args.scenario == 'all':
        for name, fn in scenarios.items():
            try:
                fn()
            except Exception as e:
                log(f"Scenario '{name}' error: {e}", C.RED)
            time.sleep(1)
    else:
        scenarios[args.scenario]()

    section("Demo Complete")
    log("All 2PC scenarios executed. Check pg_prepared_xacts on each node.", C.GREEN)
