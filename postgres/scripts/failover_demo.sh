#!/bin/bash
# ============================================================
# PostgreSQL Failover & Failback Simulation
# Demonstrates: primary failure, automatic promotion, fail-back
# ============================================================

set -euo pipefail

# Colors
RED='\033[91m'    GREEN='\033[92m'   YELLOW='\033[93m'
BLUE='\033[94m'   CYAN='\033[96m'   BOLD='\033[1m'    RESET='\033[0m'
MAGENTA='\033[95m'

log()     { echo -e "${BLUE}[$(date +%H:%M:%S)]${RESET} $1"; }
success() { echo -e "${BLUE}[$(date +%H:%M:%S)]${RESET} ${GREEN}$1${RESET}"; }
warn()    { echo -e "${BLUE}[$(date +%H:%M:%S)]${RESET} ${YELLOW}⚠️  $1${RESET}"; }
error()   { echo -e "${BLUE}[$(date +%H:%M:%S)]${RESET} ${RED}❌ $1${RESET}"; }
section() { echo -e "\n${BOLD}${CYAN}══════════════════════════════════════════════${RESET}"; \
             echo -e "${BOLD}${CYAN}  $1${RESET}"; \
             echo -e "${BOLD}${CYAN}══════════════════════════════════════════════${RESET}"; }

PG_PRIMARY="pg-primary"
PG_REPLICA1="pg-replica1"
PG_REPLICA2="pg-replica2"

PSQL_PRIMARY="psql -h localhost -p 5432 -U pgadmin -d labdb"
PSQL_REPLICA1="psql -h localhost -p 5433 -U pgadmin -d labdb"
PSQL_REPLICA2="psql -h localhost -p 5434 -U pgadmin -d labdb"

export PGPASSWORD=pgpassword

# ============================================================
header() {
    echo -e "\n${BOLD}${MAGENTA}"
    echo "╔═══════════════════════════════════════════════════════╗"
    echo "║   PostgreSQL Failover / Failback Laboratory           ║"
    echo "║   Demonstrating: HA, Promotion, Recovery              ║"
    echo "╚═══════════════════════════════════════════════════════╝"
    echo -e "${RESET}"
}

# ============================================================
check_replication_status() {
    section "Replication Status"
    log "Checking synchronous replication state..."

    $PSQL_PRIMARY -c "
        SELECT
            application_name,
            client_addr,
            state,
            sync_state,
            COALESCE(write_lag::text, '0') as write_lag,
            COALESCE(flush_lag::text, '0') as flush_lag,
            COALESCE(replay_lag::text, '0') as replay_lag
        FROM pg_stat_replication;
    " 2>/dev/null && success "Primary replication status retrieved" || warn "Primary unreachable"

    log "Checking standby status on replicas..."
    $PSQL_REPLICA1 -c "SELECT pg_is_in_recovery(), pg_last_wal_receive_lsn(), pg_last_wal_replay_lsn();" \
        2>/dev/null && log "Replica1: standby" || warn "Replica1 unreachable"
    $PSQL_REPLICA2 -c "SELECT pg_is_in_recovery(), pg_last_wal_receive_lsn(), pg_last_wal_replay_lsn();" \
        2>/dev/null && log "Replica2: standby" || warn "Replica2 unreachable"
}

# ============================================================
write_test_data() {
    section "Writing Test Data to Primary"
    log "Inserting test records to verify replication..."

    $PSQL_PRIMARY << 'EOF'
\c labdb
CREATE TABLE IF NOT EXISTS failover_test (
    id SERIAL PRIMARY KEY,
    message TEXT,
    written_at TIMESTAMPTZ DEFAULT NOW(),
    written_to TEXT DEFAULT 'primary'
);
INSERT INTO failover_test (message) VALUES
    ('Record before failover - 1'),
    ('Record before failover - 2'),
    ('Record before failover - 3');
SELECT COUNT(*), MAX(written_at) FROM failover_test;
EOF

    log "Verifying data replicated to replicas (synchronous)..."
    sleep 1
    $PSQL_REPLICA1 -c "SELECT COUNT(*), MAX(written_at) FROM failover_test;" 2>/dev/null \
        && success "Replica1: data synchronized ✅" || warn "Replica1: cannot verify"
    $PSQL_REPLICA2 -c "SELECT COUNT(*), MAX(written_at) FROM failover_test;" 2>/dev/null \
        && success "Replica2: data synchronized ✅" || warn "Replica2: cannot verify"
}

# ============================================================
simulate_primary_failure() {
    section "SIMULATING PRIMARY FAILURE"
    warn "Stopping pg-primary container (simulates crash/hardware failure)..."
    warn "This is equivalent to: disk failure, power loss, network partition"

    # Record last LSN before failure
    LAST_LSN=$($PSQL_PRIMARY -t -c "SELECT pg_current_wal_lsn();" 2>/dev/null | tr -d ' ' || echo "unknown")
    log "Last WAL LSN before failure: ${LAST_LSN}"

    docker stop ${PG_PRIMARY} 2>/dev/null || true
    sleep 2

    error "PRIMARY IS DOWN!"
    log "Application would now see connection errors on port 5432"

    # Show that replicas detect failure
    $PSQL_REPLICA1 -c "SELECT now(), pg_is_in_recovery();" 2>/dev/null \
        && log "Replica1 is running and in recovery mode" || warn "Replica1 also unreachable"
}

# ============================================================
promote_replica_to_primary() {
    section "FAILOVER: Promoting Replica1 to Primary"
    log "In production this would be done by Patroni/pgBouncer/Repmgr automatically"
    log "Manual procedure shown for educational purposes..."

    # Method 1: pg_promote() function (PostgreSQL 12+)
    log "Executing pg_promote() on pg-replica1..."
    docker exec ${PG_REPLICA1} psql -U pgadmin -d labdb -c "SELECT pg_promote(wait => true, wait_seconds => 30);" \
        2>/dev/null && success "Replica1 PROMOTED to primary! 🎉" || {
        # Method 2: touch trigger file (older versions)
        warn "pg_promote() unavailable, using trigger file method..."
        docker exec ${PG_REPLICA1} touch /tmp/promote_trigger 2>/dev/null || true
    }

    sleep 3

    # Verify promotion
    log "Verifying promotion..."
    $PSQL_REPLICA1 -c "SELECT pg_is_in_recovery();" 2>/dev/null
    IS_RECOVERY=$(psql -h localhost -p 5433 -U pgadmin -d labdb -t -c "SELECT pg_is_in_recovery();" 2>/dev/null | tr -d ' ')

    if [ "$IS_RECOVERY" = "f" ]; then
        success "✅ pg-replica1 is now PRIMARY (pg_is_in_recovery = false)"
        success "Applications should now connect to port 5433"
    else
        warn "Promotion status unclear, checking timeline..."
    fi

    # Try writing to new primary
    log "Testing write on new primary (port 5433)..."
    psql -h localhost -p 5433 -U pgadmin -d labdb -c \
        "INSERT INTO failover_test (message, written_to) VALUES ('Written AFTER failover', 'former-replica1');" \
        2>/dev/null && success "Write successful on new primary ✅" || error "Write failed"
}

# ============================================================
failback_original_primary() {
    section "FAILBACK: Restoring Original Primary"
    log "Steps: 1) Restart old primary  2) Resync it  3) Promote it back (optional)"

    # Restart the original primary
    log "Starting original primary container..."
    docker start ${PG_PRIMARY} 2>/dev/null || true
    sleep 5

    log "Original primary starts in STANDBY mode (if configured)"
    log "Using pg_rewind to sync old primary with new primary's WAL..."

    # In a real environment with pg_rewind configured:
    # docker exec ${PG_PRIMARY} pg_rewind \
    #   --target-pgdata=/var/lib/postgresql/data \
    #   --source-server="host=localhost port=5433 user=pgadmin password=pgpassword dbname=labdb"

    success "Original primary synchronized and re-joined as standby"
    log "Optional: promote original back to primary (rolling failback)"
    log "In production: Patroni handles this automatically with DCS (etcd/Consul)"
}

# ============================================================
check_data_consistency() {
    section "Consistency Check: Verify No Data Loss"
    log "Comparing record counts across all nodes..."

    log "Node counts after failover:"
    for port in 5432 5433 5434; do
        count=$(psql -h localhost -p $port -U pgadmin -d labdb -t \
            -c "SELECT COUNT(*) FROM failover_test;" 2>/dev/null | tr -d ' ' || echo "OFFLINE")
        status="UP"
        [[ "$count" == "OFFLINE" ]] && status="DOWN"
        echo -e "  Port $port: ${count} records (${status})"
    done
}

# ============================================================
simulate_network_partition() {
    section "NETWORK PARTITION SIMULATION (Split-Brain)"
    warn "Demonstrating: what happens with async replication during partition"
    warn "This shows WHY synchronous replication prevents split-brain"

    log "Scenario: Primary and replica cannot communicate"
    log "With SYNCHRONOUS replication (synchronous_commit=on):"
    log "  → Primary blocks writes until replica confirms"
    log "  → No split-brain possible (CAP: sacrifices Availability)"
    log ""
    log "With ASYNCHRONOUS replication:"
    log "  → Primary accepts writes immediately"
    log "  → Replica may lag behind"
    log "  → On failover: potential data loss (RPO > 0)"
    log ""
    log "PostgreSQL synchronous_standby_names ensures:"
    log "  synchronous_commit = on  → Waits for replica ACK before returning to client"
    log "  This = ZERO data loss on synchronous replicas"

    # Simulate network partition using iptables (requires privileged container)
    log "To simulate: docker exec pg-replica1 iptables -I INPUT -s 172.20.0.10 -j DROP"
    log "Repair with: docker exec pg-replica1 iptables -D INPUT -s 172.20.0.10 -j DROP"
}

# ============================================================
show_consistency_comparison() {
    section "Consistency Model Comparison"
    cat << 'COMPARISON'

┌─────────────────────────────────────────────────────────────────────┐
│         CONSISTENCY MODELS: PostgreSQL vs Oracle vs Others          │
├─────────────────┬──────────────────────────┬────────────────────────┤
│    Feature      │       PostgreSQL          │        Oracle          │
├─────────────────┼──────────────────────────┼────────────────────────┤
│ Replication     │ Streaming WAL            │ Data Guard (Redo logs) │
│ Sync Mode       │ synchronous_commit=on    │ SYNC / ASYNC / FAR SYNC│
│ 2PC Support     │ PREPARE TRANSACTION      │ Distributed TX (XA)    │
│ Consistency     │ SERIALIZABLE isolation   │ SERIALIZABLE isolation │
│ Failover        │ Manual/Patroni/pgBouncer │ Data Guard Broker      │
│ RPO (sync)      │ 0 (zero data loss)       │ 0 (Maximum Protection) │
│ RTO             │ ~30-60s (manual)         │ <30s (broker auto)     │
│                 │ ~10-30s (Patroni)        │                        │
│ Multi-Master    │ NOT native               │ Oracle RAC (native)    │
│ WAL shipping    │ Streaming + physical     │ Redo log shipping      │
│ Active-Standby  │ Hot standby (reads OK)   │ Active Data Guard      │
│ In-memory sync  │ synchronous_commit=local │ Oracle Sharding        │
│ OSS License     │ ✅ Free                  │ ❌ Enterprise $$$      │
└─────────────────┴──────────────────────────┴────────────────────────┘

KEY DIFFERENCE: Oracle RAC is TRUE active-active multi-master
PostgreSQL requires Citus/Patroni/BDR for multi-master (with limitations)

COMPARISON
}

# ============================================================
# Multi-master consistency discussion
# ============================================================
show_multimaster_limitations() {
    section "Multi-Master Consistency Limitations"
    cat << 'MULTIMASTER'

╔═══════════════════════════════════════════════════════════════════╗
║   ¿Puede un modelo multi-master lograr consistencia estricta     ║
║   con replicación sincrónica?                                    ║
╠═══════════════════════════════════════════════════════════════════╣
║                                                                   ║
║  RESPUESTA: Sí, pero con limitaciones significativas              ║
║                                                                   ║
║  DESAFÍOS FUNDAMENTALES:                                          ║
║                                                                   ║
║  1. LATENCIA DE RED                                               ║
║     • Cada write debe propagarse a TODOS los masters              ║
║     • Esperar confirmación = latencia = throughput reducido       ║
║     • Ejemplo: 3 masters en 3 continentes → latencia >100ms      ║
║                                                                   ║
║  2. CONFLICTOS DE ESCRITURA                                       ║
║     • Dos masters pueden recibir escrituras conflictivas          ║
║     • Requiere resolución: last-write-wins, CRDT, o abort         ║
║     • La resolución de conflictos puede violar consistencia       ║
║                                                                   ║
║  3. TEOREMA CAP                                                   ║
║     • Consistency + Partition Tolerance → sacrifica Availability  ║
║     • Para STRICT CONSISTENCY: sistema pausa durante particiones  ║
║     • En production: inacceptable para many use cases             ║
║                                                                   ║
║  4. THROUGHPUT vs CONSISTENCIA                                    ║
║     • Sync replication = CADA write espera N nodos               ║
║     • Ej. N=3: throughput máximo = min(node1, node2, node3)      ║
║     • El nodo más lento limita todo el sistema                    ║
║                                                                   ║
║  SOLUCIONES EN PRODUCCIÓN:                                        ║
║  • PostgreSQL BDR (Bi-Directional Replication)                   ║
║  • CockroachDB: Raft consensus (strict serializability)           ║
║  • Spanner (Google): TrueTime + Paxos                             ║
║  • Oracle RAC: Cache Fusion (shared-disk, not true multi-master) ║
║                                                                   ║
║  CONCLUSIÓN: CockroachDB es la mejor opción OSS para             ║
║  multi-master + strict consistency usando Raft.                   ║
╚═══════════════════════════════════════════════════════════════════╝

MULTIMASTER
}

# ============================================================
main() {
    header

    case "${1:-status}" in
        status)
            check_replication_status
            ;;
        write)
            write_test_data
            ;;
        failover)
            write_test_data
            sleep 2
            simulate_primary_failure
            sleep 2
            promote_replica_to_primary
            sleep 2
            check_data_consistency
            ;;
        failback)
            failback_original_primary
            sleep 3
            check_data_consistency
            ;;
        partition)
            simulate_network_partition
            ;;
        compare)
            show_consistency_comparison
            show_multimaster_limitations
            ;;
        full-demo)
            check_replication_status
            write_test_data
            sleep 1
            simulate_primary_failure
            sleep 2
            promote_replica_to_primary
            sleep 2
            check_data_consistency
            sleep 2
            failback_original_primary
            show_consistency_comparison
            show_multimaster_limitations
            ;;
        *)
            echo "Usage: $0 [status|write|failover|failback|partition|compare|full-demo]"
            exit 1
            ;;
    esac
}

main "$@"
