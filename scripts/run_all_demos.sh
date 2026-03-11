#!/bin/bash
# ============================================================
# Run All Lab Demonstrations
# ============================================================

set -euo pipefail
BOLD='\033[1m'; CYAN='\033[96m'; GREEN='\033[92m'; RESET='\033[0m'

header() {
    echo -e "\n${BOLD}${CYAN}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${RESET}"
    echo -e "${BOLD}${CYAN}  $1${RESET}"
    echo -e "${BOLD}${CYAN}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${RESET}\n"
}

cd "$(dirname "$0")/.."

header "PART 1: PostgreSQL - Two-Phase Commit (2PC)"
echo "Running all 2PC scenarios..."
python3 postgres/scripts/demo_2pc.py --scenario all

echo ""
header "PART 2: PostgreSQL - Replication & Failover"
bash postgres/scripts/failover_demo.sh compare

echo ""
header "PART 3: CockroachDB - Raft Consensus & Serializable Transactions"
python3 cockroachdb/scripts/demo_cockroachdb.py --scenario all

echo ""
echo -e "${BOLD}${GREEN}✅ All demonstrations complete!${RESET}"
echo ""
echo "Useful monitoring commands:"
echo "  docker stats                                  # Resource usage"
echo "  docker logs pg-primary --tail=50              # Primary WAL logs"
echo "  docker exec pg-primary psql -U pgadmin -d labdb -c 'SELECT * FROM replication_status;'"
echo "  curl http://localhost:8080/_status/nodes      # CockroachDB node status"
