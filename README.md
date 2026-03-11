# 🗄️ Distributed Database Laboratory
### Consistency Models, Distributed Transactions & Fault Tolerance

[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-blue?logo=postgresql)](https://postgresql.org)
[![CockroachDB](https://img.shields.io/badge/CockroachDB-23.2-orange)](https://cockroachlabs.com)
[![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker)](https://docker.com)

---

## Overview

This lab implements a distributed database environment with **3+ nodes per cluster** to demonstrate:

| Topic | Technology | What we learn |
|-------|-----------|----------------|
| Two-Phase Commit (2PC) | PostgreSQL × 3 nodes | Strict consistency via explicit coordinator |
| Raft Consensus | CockroachDB × 3 nodes | Automatic distributed consensus |
| Synchronous Replication | PostgreSQL WAL | Zero data-loss guarantees |
| Failure & Recovery | Docker pause/resume | Failover, failback, in-doubt resolution |
| Consistency Models | Both DBs | Strict, Serializable, Linearizable |

---

## Architecture

### Lab 1 — PostgreSQL (2PC)

```
┌─────────────────────────────────────────────────────────┐
│            COORDINATOR NODE (port 5432)                  │
│  • Transaction Manager (txn_mgr schema)                  │
│  • Global Transaction Log + Recovery                     │
│  • FDW connections to participants                       │
│  • PgAdmin UI → http://localhost:8080                   │
└─────────────────┬───────────────────────────────────────┘
                  │  2PC Protocol (PREPARE / COMMIT PREPARED)
         ┌────────┴────────┐
         ▼                 ▼
 ┌──────────────┐   ┌──────────────┐
 │  NODE 1      │   │  NODE 2      │
 │  port: 5433  │   │  port: 5434  │
 │  banking.*   │   │  commerce.*  │
 │  accounts    │   │  orders      │
 │  transfers   │   │  inventory   │
 └──────────────┘   └──────────────┘
```

### Lab 2 — CockroachDB (Raft)

```
                    CLIENT / APP LAYER
                          │
           ┌──────────────┴───────────────┐
    ┌───────┴──────┐ ┌──────┴──────┐ ┌───┴──────┐
    │   CRDB-1     │ │   CRDB-2    │ │  CRDB-3  │
    │  :26257/:8090│ │ :26258/:8091│ │:26259/:8092│
    │  Raft Leader │◄├─────────────┤►│ Follower │
    └──────────────┘ └─────────────┘ └──────────┘
    All nodes accept R/W — quorum = 2/3
```

---

## Quick Start

### Prerequisites

- Docker Engine 24+
- Docker Compose v2+
- 6 GB RAM available
- Ports free: 5432-5434, 8080, 8090-8092, 26257-26259

### Start the Labs

```bash
git clone <repo-url> && cd distributed-db-lab
chmod +x setup.sh

./setup.sh all          # Start both PostgreSQL + CockroachDB
./setup.sh postgres     # PostgreSQL 2PC lab only
./setup.sh cockroach    # CockroachDB lab only
```

### Run Demonstrations

```bash
./setup.sh demo-postgres    # All PostgreSQL 2PC scenarios
./setup.sh demo-cockroach   # All CockroachDB Raft scenarios
./setup.sh demo-failover    # Failover/failback simulation
./setup.sh demo-all         # Everything
```

### Manual Execution

```bash
# PostgreSQL 2PC scenarios
docker exec -it lab_runner python /lab/scripts/2pc_demo.py 1    # Happy path
docker exec -it lab_runner python /lab/scripts/2pc_demo.py 2    # Failure after prepare
docker exec -it lab_runner python /lab/scripts/2pc_demo.py 3    # Insufficient funds
docker exec -it lab_runner python /lab/scripts/2pc_demo.py 4    # View coordinator log
docker exec -it lab_runner python /lab/scripts/2pc_demo.py all  # All scenarios

# Failover simulation
docker exec -it lab_runner python /lab/scripts/failover_demo.py failover
docker exec -it lab_runner python /lab/scripts/failover_demo.py health
docker exec -it lab_runner python /lab/scripts/failover_demo.py recover

# CockroachDB demos
docker exec -it crdb_lab_runner python /lab/scripts/crdb_demo.py 1  # Raft transfer
docker exec -it crdb_lab_runner python /lab/scripts/crdb_demo.py 3  # Comparison table
docker exec -it crdb_lab_runner python /lab/scripts/crdb_demo.py 5  # Multi-master analysis
docker exec -it crdb_lab_runner python /lab/scripts/crdb_demo.py all
```

### Connect Manually

```bash
# PostgreSQL nodes
psql -h localhost -p 5432 -U admin -d coordinator_db
psql -h localhost -p 5433 -U admin -d node1_db
psql -h localhost -p 5434 -U admin -d node2_db

# CockroachDB (any node)
docker exec -it crdb1 cockroach sql --insecure
psql -h localhost -p 26257 -U root -d lab_db
```

---

## Lab Scenarios Explained

### PostgreSQL 2PC

#### Scenario 1: Happy Path

An e-commerce purchase spans two nodes atomically:

```
Phase 0:  BEGIN work on Node1 (debit account) + Node2 (reserve inventory)
Phase 1:  PREPARE TRANSACTION on both nodes  ← durably written to WAL
Phase 2:  COMMIT PREPARED on both nodes     ← atomic commit
```

Both nodes either commit or both rollback — guaranteed atomicity across independent databases.

#### Scenario 2: Node Failure After PREPARE (In-Doubt)

The most dangerous window in 2PC:
- Both nodes PREPARED (voted YES)
- Node 2 crashes before receiving COMMIT
- **Node 2 holds prepared transaction in `pg_prepared_xacts`** with locks active
- On recovery, coordinator replays its log and issues `COMMIT PREPARED`

```sql
-- Check in-doubt transactions on any participant
SELECT gid, prepared, owner FROM pg_prepared_xacts;

-- Manually resolve (coordinator decision)
COMMIT PREPARED 'global-txn-id-node2';
-- or
ROLLBACK PREPARED 'global-txn-id-node2';
```

#### Scenario 3: Atomic Abort

Node 1 rejects (insufficient funds) → entire transaction aborts. No inventory reservation occurs on Node 2 since we never reach PREPARE. This demonstrates 2PC atomicity: all-or-nothing.

### CockroachDB Raft

#### Scenario 1: Raft Transfer + Linearizable Reads

Every write goes through Raft:
1. Client writes to any node (gateway)
2. Gateway routes to Raft **leaseholder** for that range
3. Leader replicates to followers
4. Once **2/3 nodes ACK** → committed
5. Any node can serve linearizable reads immediately

No external coordinator. No in-doubt transactions. Leader election handles failover automatically.

#### Scenario 2: Concurrent Serializable Transactions

CockroachDB is SERIALIZABLE by default. Conflicting transactions get automatic retry:

```python
# Standard CockroachDB retry pattern
cur.execute("SAVEPOINT cockroach_restart")
# ... work ...
# On SerializationFailure (40001):
cur.execute("ROLLBACK TO SAVEPOINT cockroach_restart")
# retry with exponential backoff
```

#### Scenario 4: Quorum Tolerance

With 3 nodes, CockroachDB tolerates 1 failure. Writes continue with 2/3 quorum. PostgreSQL 2PC requires ALL nodes — zero failure tolerance.

---

## How PostgreSQL Guarantees Strict Consistency

### Synchronous Replication Levels

```sql
-- Configure on primary (postgresql.conf)
synchronous_commit = 'on'              -- local WAL flush (default)
synchronous_commit = 'remote_write'   -- replica receives WAL
synchronous_commit = 'remote_apply'   -- replica applies WAL ← strictest, zero data loss
```

### 2PC for Cross-Node Atomicity

```sql
-- The key PostgreSQL setting
max_prepared_transactions = 100   -- must be > 0 to enable 2PC

-- 2PC transaction lifecycle
BEGIN;
-- ... execute distributed work ...
PREPARE TRANSACTION 'unique-gid';    -- Phase 1: durable vote
COMMIT PREPARED 'unique-gid';        -- Phase 2: commit
-- or ROLLBACK PREPARED 'unique-gid' -- Phase 2: abort
```

### Oracle Comparison

| Feature | PostgreSQL | Oracle RAC | Oracle Data Guard |
|---------|-----------|------------|-------------------|
| Architecture | Shared-nothing (FDW) | Shared-disk (Cache Fusion) | Primary + Standby |
| Distributed txns | 2PC (developer-managed) | DLM (automatic) | N/A |
| Sync replication | `remote_apply` | Maximum Protection | Maximum Availability |
| Auto failover | Patroni + etcd | Oracle Clusterware | Data Guard Broker |
| Multi-master writes | No (primary only) | Yes (all instances) | No |

Oracle RAC uses **Cache Fusion** — dirty buffer blocks are transferred directly between instances over a high-speed interconnect, avoiding disk I/O. This is fundamentally different from PostgreSQL's 2PC but solves the same "multi-instance consistency" problem with a shared-disk model.

Oracle Data Guard's "Maximum Protection" mode is equivalent to PostgreSQL `synchronous_commit = remote_apply`: zero data loss, but write latency includes one network round-trip to the standby.

---

## Multi-Master Strict Consistency — Limitations

**Can a multi-master model achieve strict consistency with synchronous replication?**

Yes, but with these fundamental constraints:

### 1. Latency Tax
Every write must be confirmed by a quorum of masters before acknowledging.
- Same datacenter: +2-5ms overhead
- Cross-region: +50-200ms overhead
- Geographic multi-master strict consistency is very expensive

### 2. CAP Theorem Boundary
Under network partition, must choose:
- **Consistency** → stop accepting writes (CP: PostgreSQL 2PC, CockroachDB)
- **Availability** → accept writes with divergence risk (AP: Cassandra, DynamoDB)

### 3. Write Conflict Serialization
Two masters receiving conflicting writes simultaneously must serialize one. This reduces effective write throughput vs. single-master.

### 4. Clock Synchronization Requirement
Distributed conflict resolution needs globally consistent timestamps:
- CockroachDB → Hybrid Logical Clocks (HLC)
- Google Spanner → TrueTime (hardware GPS + atomic clocks)
- PostgreSQL → NTP (imperfect, bounded uncertainty)

### 5. Coordinator Bottleneck (Classic 2PC)
The coordinator is a single point of failure AND a throughput bottleneck. Raft (CockroachDB) distributes this per-range, eliminating the bottleneck.

### 6. Deadlock Complexity
Multi-master expands the distributed lock graph. Deadlock detection becomes O(n²) message complexity across nodes.

---

## Failover & Failback Reference

```bash
# Simulate node failure
docker pause pg_node2

# Check health
docker exec lab_runner python /lab/scripts/failover_demo.py health

# Any 2PC touching node2 will now fail/abort safely
# (no partial commits — node wasn't prepared before failure)

# Failback
docker unpause pg_node2

# Recover in-doubt prepared transactions
docker exec lab_runner python /lab/scripts/failover_demo.py recover
```

### Failure Point → Outcome Matrix (PostgreSQL 2PC)

| When Failure Occurs | Outcome | Recovery |
|---------------------|---------|----------|
| Before BEGIN | No impact | Auto |
| During Phase 0 (work) | Safe rollback | Auto |
| During Phase 1 (PREPARE) | Node didn't vote → ABORT | Auto |
| After all PREPAREs, before COMMIT | **IN-DOUBT** — locks held | Manual / coordinator log |
| After COMMIT sent to node1, node2 fails | node2 must commit on recovery | Coordinator replays |

---

## AWS EC2 Deployment

### Recommended Setup

```bash
# 3 EC2 t3.medium instances per lab (6 total or share)
# Security group inbound rules:
# - 5432-5434/tcp (PostgreSQL)
# - 8080/tcp (PgAdmin)
# - 26257-26259/tcp (CockroachDB SQL)
# - 8090-8092/tcp (CockroachDB Admin UI)

# Install on Amazon Linux 2
sudo yum update -y && sudo yum install docker git -y
sudo systemctl start docker
sudo usermod -aG docker ec2-user
sudo curl -L "https://github.com/docker/compose/releases/latest/download/docker-compose-$(uname -s)-$(uname -m)" \
  -o /usr/local/bin/docker-compose && sudo chmod +x /usr/local/bin/docker-compose

# Clone and run
git clone <repo> && cd distributed-db-lab && ./setup.sh all
```

---

## Repository Structure

```
distributed-db-lab/
├── README.md                       ← Documentation (this file)
├── setup.sh                        ← Main setup/run script
├── docker-compose-postgres.yml     ← PostgreSQL 3-node cluster
├── docker-compose-cockroach.yml    ← CockroachDB 3-node cluster
│
├── postgres/
│   ├── config/
│   │   ├── coordinator.conf        ← Tuned for 2PC coordination
│   │   ├── node.conf               ← Participant node config
│   │   └── pgadmin_servers.json    ← PgAdmin auto-config
│   ├── init/
│   │   ├── coordinator_init.sql    ← 2PC tracking tables + functions
│   │   ├── fdw_setup.sql           ← Foreign Data Wrapper connections
│   │   ├── node1_init.sql          ← Banking schema (accounts)
│   │   └── node2_init.sql          ← Commerce schema (orders/inventory)
│   └── scripts/
│       ├── 2pc_demo.py             ← 2PC scenarios (4 scenarios)
│       └── failover_demo.py        ← Failover/failback/recovery
│
├── cockroach/
│   ├── init/schema.sql             ← Cluster schema + seed data
│   └── scripts/crdb_demo.py        ← Raft, consistency, comparison (5 scenarios)
│
└── shared/utils/                   ← Shared utilities
```

---

## Key Monitoring Queries

### PostgreSQL

```sql
-- 2PC transaction log (our coordinator)
SELECT * FROM txn_mgr.transaction_summary;
SELECT status, global_xid, participants, error_msg
FROM txn_mgr.distributed_transactions ORDER BY started_at DESC LIMIT 10;

-- In-doubt transactions (CRITICAL to monitor)
SELECT gid, prepared, EXTRACT(EPOCH FROM NOW()-prepared) as age_secs
FROM pg_prepared_xacts;

-- Lock contention
SELECT * FROM pg_locks WHERE granted = false;

-- Active queries
SELECT pid, state, query, now() - query_start AS duration
FROM pg_stat_activity WHERE state != 'idle' ORDER BY duration DESC;
```

### CockroachDB

```sql
-- Cluster health
SELECT node_id, address, is_live, uptime_seconds FROM crdb_internal.gossip_nodes;

-- Range distribution (shows Raft groups)
SHOW RANGES FROM TABLE accounts;

-- Current node
SELECT crdb_internal.node_id(), cluster_logical_timestamp();

-- Active transactions
SELECT * FROM crdb_internal.cluster_queries;
```

---

## Conclusions

### PostgreSQL 2PC

1. **Strict consistency is achievable** but requires application-level coordination. PostgreSQL provides the primitives (`PREPARE TRANSACTION`, `COMMIT PREPARED`) — orchestration is the developer's responsibility.

2. **The "in-doubt" window is the primary operational risk** of 2PC. Robust coordinator recovery (via transaction log) is essential. Without it, participants hold locks indefinitely.

3. **`synchronous_commit = remote_apply`** guarantees zero data loss at the cost of write latency. This is equivalent to Oracle Data Guard Maximum Availability mode.

4. **FDW provides cross-node visibility** but cannot replace 2PC for atomic commits across independent PostgreSQL instances.

### CockroachDB vs PostgreSQL

1. **Raft eliminates the coordinator bottleneck** and makes in-doubt transactions impossible. The consensus is distributed per data range, not centralized.

2. **Quorum tolerance (2/3)** is a fundamental operational advantage. PostgreSQL 2PC blocks on ANY node failure during the transaction.

3. **SERIALIZABLE by default** with automatic retry is powerful but requires client-side retry logic — a higher developer responsibility than read-committed default isolation.

4. **The right tool depends on the problem**: PostgreSQL 2PC for controlled distributed transactions with known topology; CockroachDB for elastic scaling and automatic consensus management.

### Multi-Master Strict Consistency

The core answer: **multi-master strict consistency is achievable (CockroachDB, Spanner prove it) but comes with latency costs that grow with geographic distribution.** The CAP theorem is not violated — these systems choose Consistency + Partition-tolerance, sacrificing Availability under network partitions. The trade-off is: strict consistency → guaranteed correctness, at the cost of write latency and reduced availability window during failures.

---

## Limitations of This Lab

1. **Single-machine simulation**: All containers share one host. True network latency and geographic partitions cannot be perfectly replicated.

2. **Insecure connections**: No TLS. Production requires certificates for both PostgreSQL and CockroachDB.

3. **No automatic HA manager**: Missing Patroni/etcd for PostgreSQL automatic primary election. This lab focuses on 2PC mechanics.

4. **CockroachDB without geo-distribution**: Single-DC deployment hides the true latency trade-offs of cross-region strict consistency.

5. **Simplified business logic**: No saga pattern, no compensating transactions, no event sourcing — real production systems would complement 2PC with these patterns.

## Projections

| Extension | Value Added | Complexity |
|-----------|-------------|------------|
| Add Cassandra node | Demonstrate eventual vs strict comparison | Medium |
| Patroni + etcd | Auto-failover PostgreSQL primary election | High |
| Multi-region CockroachDB (3 AWS regions) | Show real geo-distribution latency | High |
| Saga Pattern implementation | Replace 2PC with compensating transactions | Medium |
| Pumba/tc-netem chaos | Real network partition simulation | Medium |
| Prometheus + Grafana | Live consistency metrics dashboard | Low-Medium |

---

*Distributed Systems Lab — Educational Use*
*License: MIT*
