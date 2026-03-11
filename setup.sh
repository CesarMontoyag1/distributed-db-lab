#!/bin/bash
# ============================================================
# LAB SETUP SCRIPT
# Distributed Database Laboratory
# PostgreSQL 2PC + CockroachDB
# ============================================================

set -e

RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
CYAN='\033[0;36m'
NC='\033[0m' # No Color

log_step() { echo -e "${CYAN}▶ $1${NC}"; }
log_ok()   { echo -e "${GREEN}✅ $1${NC}"; }
log_warn() { echo -e "${YELLOW}⚠️  $1${NC}"; }
log_err()  { echo -e "${RED}❌ $1${NC}"; }

echo -e "${CYAN}"
cat << 'EOF'
 ____  _     _        _ _           _           _     ____  ____
|  _ \(_)___| |_ _ __(_) |__  _   _| |_ ___  __| |   |  _ \| __ )
| | | | / __| __| '__| | '_ \| | | | __/ _ \/ _` |   | | | |  _ \
| |_| | \__ \ |_| |  | | |_) | |_| | ||  __/ (_| |   | |_| | |_) |
|____/|_|___/\__|_|  |_|_.__/ \__,_|\__\___|\__,_|   |____/|____/

 _          _
| |    __ _| |__
| |   / _` | '_ \
| |__| (_| | |_) |
|_____\__,_|_.__/

EOF
echo -e "${NC}"

echo "Distributed Database Lab - PostgreSQL 2PC + CockroachDB"
echo "========================================================="
echo ""

# Check prerequisites
log_step "Checking prerequisites..."

if ! command -v docker &> /dev/null; then
    log_err "Docker not found. Please install Docker."
    exit 1
fi
log_ok "Docker found: $(docker --version)"

if ! command -v docker-compose &> /dev/null && ! docker compose version &> /dev/null 2>&1; then
    log_err "Docker Compose not found."
    exit 1
fi
log_ok "Docker Compose available"

# Detect compose command
COMPOSE_CMD="docker compose"
if ! docker compose version &> /dev/null 2>&1; then
    COMPOSE_CMD="docker-compose"
fi

# Parse arguments
LAB=${1:-"all"}

# ─────────────────────────────────────────────
# Functions
# ─────────────────────────────────────────────

start_postgres_lab() {
    log_step "Starting PostgreSQL 2PC Lab..."
    $COMPOSE_CMD -f docker-compose-postgres.yml up -d
    
    log_step "Waiting for PostgreSQL nodes to be healthy..."
    for service in pg_coordinator pg_node1 pg_node2; do
        echo -n "  Waiting for $service..."
        timeout=60
        while [ $timeout -gt 0 ]; do
            if docker inspect --format='{{.State.Health.Status}}' $service 2>/dev/null | grep -q "healthy"; then
                echo -e " ${GREEN}ready${NC}"
                break
            fi
            sleep 2
            timeout=$((timeout-2))
            echo -n "."
        done
        if [ $timeout -le 0 ]; then
            log_warn "$service health check timed out, continuing..."
        fi
    done
    
    log_ok "PostgreSQL Lab ready!"
    echo ""
    echo "  Access points:"
    echo "  • Coordinator: localhost:5432 (db: coordinator_db)"
    echo "  • Node 1:      localhost:5433 (db: node1_db)"
    echo "  • Node 2:      localhost:5434 (db: node2_db)"
    echo "  • PgAdmin:     http://localhost:8080"
    echo "  • User: admin / Password: lab_password"
}

start_cockroach_lab() {
    log_step "Starting CockroachDB Lab..."
    $COMPOSE_CMD -f docker-compose-cockroach.yml up -d
    
    log_step "Waiting for CockroachDB cluster to initialize..."
    sleep 15
    
    echo -n "  Waiting for cluster init..."
    for i in $(seq 1 30); do
        if docker exec crdb1 cockroach node status --insecure --host=crdb1:26257 &>/dev/null; then
            echo -e " ${GREEN}ready${NC}"
            break
        fi
        sleep 2
        echo -n "."
    done
    
    log_ok "CockroachDB Lab ready!"
    echo ""
    echo "  Access points:"
    echo "  • Node 1 SQL:  localhost:26257"
    echo "  • Node 2 SQL:  localhost:26258"
    echo "  • Node 3 SQL:  localhost:26259"
    echo "  • Admin UI 1:  http://localhost:8090"
    echo "  • Admin UI 2:  http://localhost:8091"
    echo "  • Admin UI 3:  http://localhost:8092"
}

run_postgres_demos() {
    log_step "Running PostgreSQL 2PC demos..."
    docker exec lab_runner python /lab/scripts/2pc_demo.py all
}

run_cockroach_demos() {
    log_step "Running CockroachDB demos..."
    docker exec crdb_lab_runner python /lab/scripts/crdb_demo.py all
}

run_failover_demo() {
    log_step "Running Failover/Failback demo..."
    docker exec lab_runner python /lab/scripts/failover_demo.py failover
}

stop_all() {
    log_step "Stopping all labs..."
    $COMPOSE_CMD -f docker-compose-postgres.yml down --volumes 2>/dev/null || true
    $COMPOSE_CMD -f docker-compose-cockroach.yml down --volumes 2>/dev/null || true
    log_ok "All containers stopped and volumes removed"
}

show_status() {
    echo ""
    echo "PostgreSQL containers:"
    docker ps --filter "name=pg_" --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}" 2>/dev/null || echo "  (none running)"
    
    echo ""
    echo "CockroachDB containers:"
    docker ps --filter "name=crdb" --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}" 2>/dev/null || echo "  (none running)"
}

# ─────────────────────────────────────────────
# Main execution
# ─────────────────────────────────────────────

case "$LAB" in
    postgres|pg)
        start_postgres_lab
        ;;
    cockroach|crdb)
        start_cockroach_lab
        ;;
    all)
        start_postgres_lab
        start_cockroach_lab
        ;;
    demo-postgres|demo-pg)
        run_postgres_demos
        ;;
    demo-cockroach|demo-crdb)
        run_cockroach_demos
        ;;
    demo-failover)
        run_failover_demo
        ;;
    demo-all)
        run_postgres_demos
        run_cockroach_demos
        run_failover_demo
        ;;
    stop)
        stop_all
        ;;
    status)
        show_status
        ;;
    *)
        echo "Usage: $0 [command]"
        echo ""
        echo "Commands:"
        echo "  all              - Start both PostgreSQL and CockroachDB labs"
        echo "  postgres         - Start PostgreSQL 2PC lab only"
        echo "  cockroach        - Start CockroachDB lab only"
        echo "  demo-postgres    - Run PostgreSQL 2PC demonstrations"
        echo "  demo-cockroach   - Run CockroachDB demonstrations"
        echo "  demo-failover    - Run failover/failback simulation"
        echo "  demo-all         - Run all demonstrations"
        echo "  status           - Show container status"
        echo "  stop             - Stop all containers (removes volumes)"
        ;;
esac

echo ""
log_ok "Done! Check the README.md for detailed documentation."
