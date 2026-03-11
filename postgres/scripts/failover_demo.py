#!/usr/bin/env python3
"""
============================================================
LAB: Fault Tolerance, Failover & Failback Simulation
PostgreSQL - Distributed Nodes
============================================================
Demonstrates:
  1. Normal operation monitoring
  2. Simulated node failure detection
  3. Automatic failover logic
  4. In-doubt transaction recovery
  5. Fail-back procedure
============================================================
"""

import psycopg2
import subprocess
import time
import sys
import os
import threading
from datetime import datetime
from colorama import Fore, Style, init
from tabulate import tabulate

init(autoreset=True)

NODES = {
    "coordinator": {
        "host": os.getenv("COORD_HOST", "localhost"),
        "port": int(os.getenv("COORD_PORT", 5432)),
        "dbname": "coordinator_db",
        "user": os.getenv("DB_USER", "admin"),
        "password": os.getenv("DB_PASS", "lab_password"),
        "container": "pg_coordinator",
    },
    "node1": {
        "host": os.getenv("NODE1_HOST", "localhost"),
        "port": int(os.getenv("NODE1_PORT", 5433)),
        "dbname": "node1_db",
        "user": os.getenv("DB_USER", "admin"),
        "password": os.getenv("DB_PASS", "lab_password"),
        "container": "pg_node1",
    },
    "node2": {
        "host": os.getenv("NODE2_HOST", "localhost"),
        "port": int(os.getenv("NODE2_PORT", 5434)),
        "dbname": "node2_db",
        "user": os.getenv("DB_USER", "admin"),
        "password": os.getenv("DB_PASS", "lab_password"),
        "container": "pg_node2",
    },
}


def ts():
    return datetime.now().strftime("%H:%M:%S.%f")[:-3]


def log(level, msg):
    colors = {
        "INFO": Fore.BLUE,
        "OK": Fore.GREEN,
        "WARN": Fore.YELLOW,
        "ERROR": Fore.RED,
        "STEP": Fore.CYAN,
    }
    color = colors.get(level, "")
    print(f"[{ts()}] {color}[{level:5s}]{Style.RESET_ALL} {msg}")


# ─────────────────────────────────────────────
# Health Checks
# ─────────────────────────────────────────────

def check_node_health(node_name, config):
    """Returns (is_healthy, latency_ms, details)"""
    start = time.time()
    try:
        dsn = {k: v for k, v in config.items() if k != "container"}
        conn = psycopg2.connect(**dsn, connect_timeout=3)
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute("SELECT version(), pg_is_in_recovery(), NOW()")
            row = cur.fetchone()
            cur.execute("SELECT count(*) FROM pg_prepared_xacts")
            prepared_count = cur.fetchone()[0]
        conn.close()
        latency = (time.time() - start) * 1000
        return True, latency, {
            "version": row[0].split(" ")[1],
            "in_recovery": row[1],
            "prepared_txns": prepared_count,
        }
    except Exception as e:
        latency = (time.time() - start) * 1000
        return False, latency, {"error": str(e)}


def health_check_all():
    """Check all nodes and display a status table."""
    rows = []
    all_healthy = True
    for name, config in NODES.items():
        healthy, latency, details = check_node_health(name, config)
        all_healthy = all_healthy and healthy
        status_icon = "✅ UP" if healthy else "❌ DOWN"
        rows.append([
            name,
            status_icon,
            f"{latency:.1f}ms",
            details.get("version", "-"),
            details.get("prepared_txns", "-"),
            details.get("error", "")[:50],
        ])
    print(f"\n{Fore.CYAN}{'─'*70}")
    print(f"  🏥 Cluster Health Check - {ts()}")
    print(f"{'─'*70}{Style.RESET_ALL}")
    print(tabulate(rows,
                  headers=["Node", "Status", "Latency", "PG Version", "Prepared Txns", "Error"],
                  tablefmt="simple"))
    return all_healthy


def get_prepared_xacts(node_name, config):
    """Get list of in-doubt prepared transactions."""
    try:
        dsn = {k: v for k, v in config.items() if k != "container"}
        conn = psycopg2.connect(**dsn, connect_timeout=3)
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute("""
                SELECT gid, prepared, owner, database,
                       EXTRACT(EPOCH FROM (NOW() - prepared))::int as age_secs
                FROM pg_prepared_xacts
                ORDER BY prepared
            """)
            rows = cur.fetchall()
        conn.close()
        return rows
    except:
        return []


# ─────────────────────────────────────────────
# Docker-based failure simulation
# ─────────────────────────────────────────────

def simulate_node_failure(container_name):
    """Pause a docker container to simulate network failure."""
    log("WARN", f"⚡ Simulating failure: pausing container '{container_name}'")
    result = subprocess.run(
        ["docker", "pause", container_name],
        capture_output=True, text=True
    )
    if result.returncode == 0:
        log("ERROR", f"Container '{container_name}' PAUSED (simulating crash/partition)")
        return True
    else:
        log("WARN", f"Docker pause failed (running outside docker?): {result.stderr[:100]}")
        log("INFO", "Simulating failure logically instead")
        return False


def simulate_node_recovery(container_name):
    """Resume a paused docker container."""
    log("STEP", f"🔄 Resuming container '{container_name}' (FAILBACK)")
    result = subprocess.run(
        ["docker", "unpause", container_name],
        capture_output=True, text=True
    )
    if result.returncode == 0:
        log("OK", f"Container '{container_name}' RESUMED")
        return True
    else:
        log("WARN", f"Docker unpause failed: {result.stderr[:100]}")
        return False


# ─────────────────────────────────────────────
# Failover Logic
# ─────────────────────────────────────────────

class DistributedCoordinator:
    """Simulates a coordinator with failover awareness."""

    def __init__(self):
        self.node_status = {name: True for name in NODES}
        self.failed_nodes = []
        self.lock = threading.Lock()

    def mark_failed(self, node_name):
        with self.lock:
            self.node_status[node_name] = False
            if node_name not in self.failed_nodes:
                self.failed_nodes.append(node_name)

    def mark_recovered(self, node_name):
        with self.lock:
            self.node_status[node_name] = True
            if node_name in self.failed_nodes:
                self.failed_nodes.remove(node_name)

    def get_available_nodes(self):
        with self.lock:
            return [n for n, healthy in self.node_status.items() if healthy]

    def can_proceed(self, required_nodes):
        """Check if 2PC can proceed (requires ALL participant nodes)."""
        available = self.get_available_nodes()
        missing = [n for n in required_nodes if n not in available]
        return len(missing) == 0, missing

    def recover_in_doubt(self):
        """Recover prepared transactions after node recovers."""
        log("STEP", "Checking for in-doubt (prepared) transactions to recover...")
        recovered = []

        for node_name, config in NODES.items():
            if node_name == "coordinator":
                continue
            prepared = get_prepared_xacts(node_name, config)
            if prepared:
                log("WARN", f"Found {len(prepared)} in-doubt transaction(s) on {node_name}:")
                for row in prepared:
                    gid, prepared_at, owner, db, age = row
                    log("WARN", f"  GID={gid}, Age={age}s, Owner={owner}")

                    # Query coordinator to determine fate
                    try:
                        coord_dsn = {k: v for k, v in NODES["coordinator"].items()
                                    if k != "container"}
                        conn = psycopg2.connect(**coord_dsn, connect_timeout=3)
                        conn.autocommit = True
                        with conn.cursor() as cur:
                            cur.execute("""
                                SELECT status FROM txn_mgr.distributed_transactions
                                WHERE global_xid LIKE %s
                            """, (f"%{gid.split('-NODE')[0]}%",))
                            coord_row = cur.fetchone()
                        conn.close()

                        coord_status = coord_row[0] if coord_row else "UNKNOWN"
                        log("INFO", f"  Coordinator says: {coord_status} for {gid}")

                        # Resolve the in-doubt transaction
                        node_dsn = {k: v for k, v in config.items() if k != "container"}
                        node_conn = psycopg2.connect(**node_dsn, connect_timeout=3)
                        node_conn.autocommit = True
                        with node_conn.cursor() as cur:
                            if coord_status == "COMMITTED":
                                cur.execute(f"COMMIT PREPARED '{gid}'")
                                action = "COMMITTED"
                            else:
                                cur.execute(f"ROLLBACK PREPARED '{gid}'")
                                action = "ROLLED BACK"
                        node_conn.close()
                        log("OK", f"  ✅ Resolved {gid}: {action}")
                        recovered.append((node_name, gid, action))
                    except Exception as e:
                        log("ERROR", f"  Failed to resolve {gid}: {e}")

        if not recovered:
            log("OK", "No in-doubt transactions found - cluster is clean ✓")
        return recovered


# ══════════════════════════════════════════════════════════════
# DEMO SEQUENCES
# ══════════════════════════════════════════════════════════════

def demo_failover_sequence():
    """
    Full failover demonstration:
    1. Normal operation
    2. Detect node failure
    3. Failover (abort in-flight txns)
    4. Recovery/Failback
    5. Resolve in-doubt transactions
    """
    print(f"\n{Fore.MAGENTA}{'='*65}")
    print(f"  🔥 FAILOVER & FAILBACK SIMULATION")
    print(f"  Demonstrates fault tolerance in distributed PostgreSQL")
    print(f"{'='*65}{Style.RESET_ALL}")

    coordinator = DistributedCoordinator()

    # Step 1: Verify initial health
    log("STEP", "=== STEP 1: Initial Health Check ===")
    health_check_all()
    time.sleep(1)

    # Step 2: Run normal transactions
    log("STEP", "\n=== STEP 2: Normal Operations (Background) ===")
    log("INFO", "The cluster is healthy. 2PC transactions can proceed normally.")
    log("INFO", "Run: python 2pc_demo.py all  to see normal operation")

    # Step 3: Simulate node2 failure
    log("STEP", "\n=== STEP 3: Simulating Node 2 Failure ===")
    container = NODES["node2"]["container"]
    failed = simulate_node_failure(container)
    coordinator.mark_failed("node2")
    time.sleep(2)

    # Step 4: Health check shows failure
    log("STEP", "\n=== STEP 4: Health Check Post-Failure ===")
    health_check_all()

    # Step 5: Attempt transaction with failed node
    log("STEP", "\n=== STEP 5: Attempt 2PC with node2 DOWN ===")
    can_proceed, missing = coordinator.can_proceed(["node1", "node2"])
    if not can_proceed:
        log("ERROR", f"Cannot proceed - missing nodes: {missing}")
        log("WARN", "2PC ABORTED: Cannot guarantee atomicity without all participants")
        log("INFO", "This is CORRECT behavior - strict consistency requires all nodes")
        log("INFO", "Alternatives: Degrade to read-only, queue for later, use saga pattern")
    else:
        log("OK", "All nodes available - can proceed")

    # Step 6: Wait and then failback
    wait_time = 5
    log("STEP", f"\n=== STEP 6: Waiting {wait_time}s then FAILBACK ===")
    for i in range(wait_time, 0, -1):
        print(f"\r  {Fore.YELLOW}Failback in {i}s...{Style.RESET_ALL}", end="", flush=True)
        time.sleep(1)
    print()

    # Failback
    log("STEP", "\n=== STEP 7: FAILBACK - Restoring Node 2 ===")
    if failed:
        simulate_node_recovery(container)
    coordinator.mark_recovered("node2")
    time.sleep(3)

    # Wait for node to be ready
    log("INFO", "Waiting for node to become healthy...")
    for attempt in range(10):
        healthy, latency, _ = check_node_health("node2", NODES["node2"])
        if healthy:
            log("OK", f"Node 2 is UP again! Latency: {latency:.1f}ms")
            break
        time.sleep(2)
        print(f"  Attempt {attempt+1}/10...")

    # Step 8: Health check post failback
    log("STEP", "\n=== STEP 8: Health Check Post-Failback ===")
    health_check_all()

    # Step 9: Recover in-doubt transactions
    log("STEP", "\n=== STEP 9: In-Doubt Transaction Recovery ===")
    coordinator.recover_in_doubt()

    # Step 10: Show prepared xacts status
    log("STEP", "\n=== STEP 10: Final Prepared Transactions Status ===")
    for node_name, config in NODES.items():
        if node_name == "coordinator":
            continue
        prepared = get_prepared_xacts(node_name, config)
        if prepared:
            log("WARN", f"{node_name}: {len(prepared)} prepared transactions remaining")
        else:
            log("OK", f"{node_name}: No in-doubt transactions ✓")

    log("OK", "\n✅ Failover/Failback cycle complete!")
    print(f"""
  Summary of what happened:
  ┌─────────────────────────────────────────────────────────┐
  │ 1. Normal operation: 2PC works across all 3 nodes       │
  │ 2. Node 2 failed: New 2PC transactions ABORTED safely   │
  │ 3. No partial commits: strict consistency maintained    │
  │ 4. Node 2 recovered: In-doubt txns resolved             │
  │ 5. Cluster back to full operational capacity            │
  └─────────────────────────────────────────────────────────┘
    """)


def demo_continuous_monitoring():
    """Continuous health monitoring loop."""
    log("STEP", "Starting continuous monitoring (Ctrl+C to stop)")
    try:
        while True:
            health_check_all()
            time.sleep(10)
    except KeyboardInterrupt:
        log("INFO", "Monitoring stopped")


if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else "failover"
    
    if cmd == "health":
        health_check_all()
    elif cmd == "monitor":
        demo_continuous_monitoring()
    elif cmd == "recover":
        coord = DistributedCoordinator()
        coord.recover_in_doubt()
    elif cmd == "failover":
        demo_failover_sequence()
    else:
        print("Usage: python failover_demo.py [health|monitor|recover|failover]")
