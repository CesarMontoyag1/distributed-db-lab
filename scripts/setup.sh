#!/bin/bash
# ============================================================
# Lab Setup Script - Distributed Database Laboratory
# ============================================================
set -euo pipefail

RED='\033[91m'; GREEN='\033[92m'; YELLOW='\033[93m'
BLUE='\033[94m'; CYAN='\033[96m'; BOLD='\033[1m'; RESET='\033[0m'

log()     { echo -e "${BLUE}[$(date +%H:%M:%S)]${RESET} $1"; }
success() { echo -e "${BLUE}[$(date +%H:%M:%S)]${RESET} ${GREEN}✅ $1${RESET}"; }
warn()    { echo -e "${BLUE}[$(date +%H:%M:%S)]${RESET} ${YELLOW}⚠️  $1${RESET}"; }
error()   { echo -e "${BLUE}[$(date +%H:%M:%S)]${RESET} ${RED}❌ $1${RESET}"; exit 1; }

header() {
    echo -e "\n${BOLD}${CYAN}"
    echo "╔═══════════════════════════════════════════════════════════╗"
    echo "║     Distributed Database Lab - Setup & Validation         ║"
    echo "║     PostgreSQL (2PC) + CockroachDB (Raft)                 ║"
    echo "╚═══════════════════════════════════════════════════════════╝"
    echo -e "${RESET}"
}

check_dependencies() {
    log "Checking dependencies..."
    command -v docker   >/dev/null 2>&1 || error "docker not found"
    command -v docker-compose >/dev/null 2>&1 || command -v docker compose >/dev/null 2>&1 || error "docker-compose not found"
    command -v python3  >/dev/null 2>&1 || warn "python3 not found (needed for demo scripts)"
    success "Dependencies OK"
}

create_archive_dir() {
    log "Creating WAL archive directory..."
    mkdir -p /tmp/pg_archive 2>/dev/null || true
}

start_cluster() {
    log "Starting all containers..."

    # Pull images first
    docker pull postgres:15 2>/dev/null || true
    docker pull cockroachdb/cockroach:v23.1.11 2>/dev/null || true

    # Start PostgreSQL first
    log "Starting PostgreSQL cluster..."
    docker-compose up -d pg-primary pg-node2 pg-node3
    sleep 10

    log "Waiting for PostgreSQL primary to be healthy..."
    for i in {1..30}; do
        if docker exec pg-primary pg_isready -U pgadmin -d labdb 2>/dev/null; then
            success "PostgreSQL primary is ready"
            break
        fi
        echo -n "."
        sleep 2
    done

    # Start replicas
    log "Starting PostgreSQL replicas..."
    docker-compose up -d pg-replica1 pg-replica2
    sleep 15

    # Start CockroachDB
    log "Starting CockroachDB cluster..."
    docker-compose up -d crdb-node1 crdb-node2 crdb-node3
    sleep 10

    log "Initializing CockroachDB cluster..."
    docker-compose up -d crdb-init
    sleep 15

    # Start monitoring
    log "Starting monitoring stack..."
    docker-compose up -d prometheus grafana 2>/dev/null || warn "Monitoring not started (optional)"

    success "All services started!"
}

validate_setup() {
    log "Validating setup..."

    echo ""
    log "=== PostgreSQL Status ==="
    export PGPASSWORD=pgpassword

    for port in 5432 5433 5434 5435 5436; do
        if psql -h localhost -p $port -U pgadmin -d postgres -c "SELECT version();" >/dev/null 2>&1; then
            success "Port $port: PostgreSQL responding"
        else
            warn "Port $port: Not responding"
        fi
    done

    # Check replication
    log "Checking replication..."
    psql -h localhost -p 5432 -U pgadmin -d labdb -c \
        "SELECT application_name, state, sync_state FROM pg_stat_replication;" 2>/dev/null || true

    echo ""
    log "=== CockroachDB Status ==="
    for port in 26257 26258 26259; do
        if curl -sf "http://localhost:${port/26257/8080}" >/dev/null 2>&1 ||
           psql -h localhost -p $port -U root -d bankdb >/dev/null 2>&1; then
            success "Port $port: CockroachDB responding"
        else
            warn "Port $port: Not responding yet"
        fi
    done

    echo ""
    log "=== Monitoring ==="
    curl -sf http://localhost:9090/-/healthy >/dev/null && success "Prometheus: OK" || warn "Prometheus: Not available"
    curl -sf http://localhost:3000/api/health >/dev/null && success "Grafana: OK" || warn "Grafana: Not available"
}

install_python_deps() {
    log "Installing Python dependencies..."
    pip3 install psycopg2-binary 2>/dev/null || \
    pip install psycopg2-binary 2>/dev/null || \
    warn "Could not install psycopg2 automatically. Run: pip3 install psycopg2-binary"
}

print_access_info() {
    echo -e "\n${BOLD}${GREEN}"
    echo "╔═══════════════════════════════════════════════════════════╗"
    echo "║                  Access Information                       ║"
    echo "╠═══════════════════════════════════════════════════════════╣"
    echo "║  PostgreSQL Primary      localhost:5432  (labdb/bankdb)   ║"
    echo "║  PostgreSQL Replica1     localhost:5433                   ║"
    echo "║  PostgreSQL Replica2     localhost:5434                   ║"
    echo "║  PostgreSQL Node2        localhost:5435  (bankdb_node2)   ║"
    echo "║  PostgreSQL Node3        localhost:5436  (bankdb_node3)   ║"
    echo "║  User: pgadmin / Pass: pgpassword                         ║"
    echo "╠═══════════════════════════════════════════════════════════╣"
    echo "║  CockroachDB Node1       localhost:26257 (bankdb)         ║"
    echo "║  CockroachDB Node2       localhost:26258                  ║"
    echo "║  CockroachDB Node3       localhost:26259                  ║"
    echo "║  CockroachDB UI          http://localhost:8080             ║"
    echo "╠═══════════════════════════════════════════════════════════╣"
    echo "║  Grafana Dashboard       http://localhost:3000 (admin)    ║"
    echo "║  Prometheus              http://localhost:9090             ║"
    echo "╚═══════════════════════════════════════════════════════════╝"
    echo -e "${RESET}"

    echo -e "${BOLD}${CYAN}Quick Start Demo Commands:${RESET}"
    echo "  # Run 2PC scenarios:"
    echo "  python3 postgres/scripts/demo_2pc.py --scenario all"
    echo ""
    echo "  # Run failover demo:"
    echo "  bash postgres/scripts/failover_demo.sh full-demo"
    echo ""
    echo "  # Run CockroachDB demo:"
    echo "  python3 cockroachdb/scripts/demo_cockroachdb.py --scenario all"
    echo ""
    echo "  # Run everything:"
    echo "  bash scripts/run_all_demos.sh"
    echo ""
}

teardown() {
    log "Stopping and removing all containers..."
    docker-compose down -v
    success "Lab torn down"
}

# ============================================================
case "${1:-setup}" in
    setup)
        header
        check_dependencies
        create_archive_dir
        install_python_deps
        start_cluster
        sleep 5
        validate_setup
        print_access_info
        ;;
    validate)
        validate_setup
        ;;
    teardown)
        teardown
        ;;
    restart)
        teardown
        sleep 3
        header
        start_cluster
        sleep 5
        validate_setup
        print_access_info
        ;;
    info)
        print_access_info
        ;;
    *)
        echo "Usage: $0 [setup|validate|teardown|restart|info]"
        exit 1
        ;;
esac
