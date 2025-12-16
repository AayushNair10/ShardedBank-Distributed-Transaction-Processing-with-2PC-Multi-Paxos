# ShardedBank: Distributed Transaction Processing with 2PC + Multi-Paxos

> Fault-tolerant distributed transaction processing with Multi-Paxos consensus and Two-Phase Commit over a partitioned key-value store

## Overview

A distributed banking system implementing **Multi-Paxos** for intra-shard consensus and **Two-Phase Commit (2PC)** for cross-shard atomicity. The system partitions 9,000 data items across 3 clusters (9 nodes total), providing linearizable transactions with fault tolerance under the fail-stop model.

## System Architecture

```
                              ┌─────────────────┐
                              │  Client Process │
                              │  (csv_parse.py) │
                              └────────┬────────┘
                                       │
           ┌───────────────────────────┼───────────────────────────┐
           │                           │                           │
           ▼                           ▼                           ▼
   ┌───────────────┐           ┌───────────────┐           ┌───────────────┐
   │  Cluster C1   │◄─────────►│  Cluster C2   │◄─────────►│  Cluster C3   │
   │   (Shard d1)  │   2PC     │   (Shard d2)  │   2PC     │   (Shard d3)  │
   └───────┬───────┘           └───────┬───────┘           └───────┬───────┘
           │                           │                           │
    ┌──────┼──────┐             ┌──────┼──────┐             ┌──────┼──────┐
    │      │      │             │      │      │             │      │      │
   n1     n2     n3            n4     n5     n6            n7     n8     n9
 (leader)                    (leader)                    (leader)
    │      │      │             │      │      │             │      │      │
    ▼      ▼      ▼             ▼      ▼      ▼             ▼      ▼      ▼
 ┌─────┐┌─────┐┌─────┐       ┌─────┐┌─────┐┌─────┐       ┌─────┐┌─────┐┌─────┐
 │K-V  ││K-V  ││K-V  ││K-V  ││K-V  ││K-V  ││K-V  ││K-V  ││K-V  │
 │Store││Store││Store│       │Store││Store││Store│       │Store││Store││Store│
 └─────┘└─────┘└─────┘       └─────┘└─────┘└─────┘       └─────┘└─────┘└─────┘
   [1-3000]                   [3001-6000]                 [6001-9000]
```

## Core Components

| File                  | Responsibility                                                                     |
| --------------------- | ---------------------------------------------------------------------------------- |
| `paxos/paxos.py`      | Multi-Paxos state machine: ballot management, accept/commit logic, leader election |
| `paxos/storage.py`    | Persistent key-value store interface with WAL support                              |
| `paxos/checkpoint.py` | Snapshot creation and log truncation for recovery                                  |
| `driver_2pc.py`       | 2PC coordinator/participant logic, EnhancedNode wrapper, cross-cluster messaging   |
| `cluster.py`          | Cluster abstraction and intra-cluster communication                                |
| `config_clusters.py`  | Node addresses, shard mappings, timeout configurations                             |
| `client.py`           | Request routing, retry logic, timestamp management                                 |
| `csv_parse.py`        | Test case parsing and transaction dispatch                                         |
| `reshard.py`          | Hypergraph partitioning (KaHyPar) and data migration                               |

## Protocol Details

### Multi-Paxos Consensus

**Stable-leader optimization**: A single `PREPARE` phase establishes leadership for multiple transactions, reducing round-trips from 2 to 1 per transaction during normal operation.

```
Leader Election (on timeout or startup):
─────────────────────────────────────────
  Proposer                    Acceptors
     │                            │
     │───── PREPARE(ballot) ─────►│
     │                            │
     │◄──── PROMISE(ballot, ──────│
     │        AcceptLog)          │
     │                            │
     │───── NEW-VIEW(ballot, ─────►│
     │        merged AcceptLog)   │

Normal Operation (stable leader):
─────────────────────────────────────────
  Leader                      Followers
     │                            │
     │───── ACCEPT(b, seq, m) ────►│
     │                            │
     │◄──── ACCEPTED(b, seq) ─────│
     │        (f+1 required)      │
     │                            │
     │───── COMMIT(b, seq, m) ────►│
     │                            │
     │──── REPLY(result) ────► Client
```

**Ballot Structure**: `(counter, node_id)` - lexicographically ordered to ensure uniqueness and leader identification.

**AcceptLog**: Array of `(ballot, seq, value)` tuples transmitted during leader election to recover uncommitted entries.

### Two-Phase Commit (2PC)

Cross-shard transactions require atomic commitment across clusters. Each phase is itself replicated via Paxos within each cluster.

```
Cross-Shard Transaction: (sender ∈ C1, receiver ∈ C2)
═══════════════════════════════════════════════════════

Phase 1 - Prepare:
──────────────────
  C1 (Coordinator)                    C2 (Participant)
        │                                    │
        │  1. Lock sender                    │
        │  2. Check balance ≥ amt            │
        │  3. Paxos(ACCEPT, P, txn)          │
        │                                    │
        │──────── PREPARE(txn) ─────────────►│
        │                                    │
        │                           4. Lock receiver
        │                           5. Paxos(ACCEPT, P, txn)
        │                           6. Execute, update WAL
        │                                    │
        │◄─────── PREPARED(txn) ─────────────│
        │     (or ABORT if lock held)        │

Phase 2 - Commit:
─────────────────
        │                                    │
        │  7. Paxos(ACCEPT, C, txn)          │
        │  8. Release lock                   │
        │                                    │
        │──────── COMMIT(txn) ──────────────►│
        │                                    │
        │                           9. Paxos(ACCEPT, C, txn)
        │                          10. Release lock
        │                          11. Clear WAL entry
        │                                    │
        │◄──────── ACK(txn) ─────────────────│
        │                                    │
   REPLY ──► Client
```

**Consensus Markers**: Accept messages include phase indicator:

- `P` (Prepare): First Paxos round, transaction tentatively applied
- `C` (Commit): Second Paxos round, transaction finalized
- `A` (Abort): Rollback via WAL, release locks

### Locking Protocol

Strict 2PL (Two-Phase Locking) per shard:

| Scenario                | Coordinator Behavior          | Participant Behavior  |
| ----------------------- | ----------------------------- | --------------------- |
| Lock available          | Acquire → Proceed             | Acquire → PREPARED    |
| Lock held (coordinator) | Skip transaction, retry later | —                     |
| Lock held (participant) | —                             | Paxos(A) → ABORT      |
| Timeout                 | Paxos(A) → Abort → Rollback   | Wait for COMMIT/ABORT |

### Write-Ahead Logging (WAL)

Before executing a cross-shard transaction, nodes log:

```
WAL Entry: { txn_id, old_balance, new_balance, phase: PREPARED }
```

On abort, WAL enables rollback:

```python
def rollback(txn_id):
    entry = wal.get(txn_id)
    storage.set(entry.client_id, entry.old_balance)
    wal.delete(txn_id)
    locks.release(entry.client_id)
```

## Data Model

| Parameter         | Value                   |
| ----------------- | ----------------------- |
| Total data items  | 9,000                   |
| Initial balance   | 10 units each           |
| Clusters          | 3                       |
| Nodes per cluster | 3 (f=1 fault tolerance) |
| Total nodes       | 9                       |

**Shard Mapping (Range Partitioning)**:

| Cluster | Leader | Nodes      | Key Range    |
| ------- | ------ | ---------- | ------------ |
| C1      | n1     | n1, n2, n3 | [1, 3000]    |
| C2      | n4     | n4, n5, n6 | [3001, 6000] |
| C3      | n7     | n7, n8, n9 | [6001, 9000] |

## API Reference

### Transaction Types

```python
# Balance query (read-only) - returns current balance
(sender_id)                    # e.g., (4005)

# Transfer (read-write) - atomic balance transfer
(sender_id, receiver_id, amt)  # e.g., (100, 3500, 25)
```

### System Functions

```python
PrintBalance(client_id)   # Balance across all replicas in shard
# Output: n4: 8, n5: 8, n6: 8

PrintDB()                 # All modified balances across all 9 nodes

PrintView()               # NEW-VIEW messages from leader elections

Performance()             # Throughput (txn/s) and latency (ms)

PrintReshard()            # Trigger resharding, output migrations
# Output: [(2007, c1, c2), (5001, c2, c1), ...]
```

### Test Commands

```csv
# Fail node (simulates crash - stops processing, resets timer)
F(n3)

# Recover node (rejoins cluster, catches up via NEW-VIEW)
R(n3)
```

## Benchmarking

YCSB-style workload generator with three configurable dimensions:

| Parameter              | Flag                | Range                               | Default |
| ---------------------- | ------------------- | ----------------------------------- | ------- |
| Read percentage        | `--read-pct`        | 0-100%                              | 50%     |
| Cross-shard percentage | `--cross-shard-pct` | 0-100%                              | 20%     |
| Zipfian skew           | `--skew`            | 0.0 (uniform) - 1.0 (highly skewed) | 0.0     |

```bash
# High contention workload
python benchmark.py --read-pct 10 --cross-shard-pct 40 --skew 0.8 --txns 10000

# Read-heavy uniform workload
python benchmark.py --read-pct 80 --cross-shard-pct 10 --skew 0.0 --txns 30000
```

## Shard Redistribution

**Goal**: Minimize cross-shard transactions while maintaining balanced shard sizes.

**Algorithm**: Hypergraph partitioning via KaHyPar with greedy fallback

- Vertices = data items
- Hyperedges = transactions (connecting accessed items)
- Objective = min-cut partitioning into 3 balanced groups

```python
# Trigger after collecting N transactions
PrintReshard()

# Migration output format
# (data_item, source_cluster, destination_cluster)
[(2007, c1, c2), (5123, c2, c3), (8901, c3, c1)]
```

## Failure Handling

| Failure Type            | Detection                  | Recovery                              |
| ----------------------- | -------------------------- | ------------------------------------- |
| Follower crash          | Leader timeout on ACCEPTED | Continue with remaining quorum        |
| Leader crash            | Follower timeout           | PREPARE with higher ballot, NEW-VIEW  |
| Coordinator crash (2PC) | Participant timeout        | Block until coordinator recovers      |
| Participant crash (2PC) | Coordinator timeout        | Retry PREPARE/COMMIT on recovery      |
| Network partition       | Message timeouts           | Leader election in majority partition |

## Project Structure

```
2PC-AayushNair10/
├── paxos/
│   ├── __init__.py
│   ├── paxos.py           # Core Paxos state machine
│   ├── storage.py         # K-V store with persistence
│   └── checkpoint.py      # Snapshotting and log compaction
├── driver_2pc.py          # 2PC protocol + EnhancedNode wrapper
├── cluster.py             # Cluster management
├── config_clusters.py     # Network and shard configuration
├── client.py              # Client request handling
├── csv_parse.py           # Test case parser
├── reshard.py             # KaHyPar integration + migration
├── test.csv               # Test cases
└── README.md
```

## Performance Characteristics

| Metric             | Intra-Shard          | Cross-Shard                   |
| ------------------ | -------------------- | ----------------------------- |
| Message complexity | O(n) per cluster     | O(n) per cluster × 2 clusters |
| Round trips        | 1 (stable leader)    | 4 (2×Paxos + 2PC)             |
| Locks held         | 2 (sender, receiver) | 2 (sender, receiver)          |
| WAL writes         | 0                    | 2 (prepare, commit)           |

**Target Performance**:

- Intra-shard: 1,000+ txns/sec per cluster
- Cross-shard: 500+ txns/sec
- Total system: 3,000+ txns/sec aggregate

## References

1. Lamport, L. (2001). _Paxos Made Simple_. ACM SIGACT News 32(4).
2. Gray, J. & Reuter, A. (1993). _Transaction Processing: Concepts and Techniques_. Morgan Kaufmann.
3. Cooper, B. et al. (2010). _Benchmarking Cloud Serving Systems with YCSB_. SoCC '10.
4. Schlag, S. et al. (2016). _k-way Hypergraph Partitioning via n-Level Recursive Bisection_. ALENEX.

---
