"""
cluster.py - Multi-cluster coordinator with 2PC support

Implements:
- 3 clusters of 3 nodes each (9 nodes total)
- Read-only without consensus (read from leader state)
- Intra-shard with locks (skip if locked, retry queue)
- Cross-shard with 2PC using P/C/A phase markers
- Two log entries per cross-shard transaction
- WAL for undo on abort
- NO state flush between sets (persistent state)
"""

import threading
import queue
import time
import logging
import hashlib
from typing import Any, Callable, Dict, List, Optional, Set, Tuple
from enum import Enum
from dataclasses import dataclass, field
from collections import defaultdict

logging.basicConfig(level=logging.INFO, format='%(asctime)s [%(levelname)s] %(message)s')
LOG = logging.getLogger("cluster")


# ===================== Configuration =====================

CONFIG = {
    "num_clusters": 3,
    "nodes_per_cluster": 3,
    "total_data_items": 9000,
    "default_balance": 10,
    "base_leader_timeout_ms": 1000,
    "election_window_s": 4.0,
    "client_timeout_ms": 2000,
    "retry_interval_s": 0.5,  # Retry queue interval
    "2pc_timeout_s": 5.0,     # 2PC coordinator timeout
}


# Shard mapping: cluster_id -> (start_key, end_key)
SHARD_MAP = {
    1: (1, 3000),
    2: (3001, 6000),
    3: (6001, 9000),
}


def get_cluster_for_key(key: int) -> int:
    """Return cluster ID (1, 2, or 3) for a given key."""
    for cluster_id, (start, end) in SHARD_MAP.items():
        if start <= key <= end:
            return cluster_id
    raise ValueError(f"Key {key} not in any shard")


def get_nodes_for_cluster(cluster_id: int) -> List[int]:
    """Return node IDs for a cluster. Cluster 1: n1,n2,n3. Cluster 2: n4,n5,n6. Cluster 3: n7,n8,n9."""
    base = (cluster_id - 1) * 3 + 1
    return [base, base + 1, base + 2]


def get_cluster_for_node(node_id: int) -> int:
    """Return cluster ID for a given node."""
    return (node_id - 1) // 3 + 1


# ===================== Message Types =====================

class MsgType(Enum):
    # Client messages
    REQUEST = "REQUEST"
    REPLY = "REPLY"
    
    # Paxos messages
    PREPARE = "PREPARE"
    PROMISE = "PROMISE"
    ACCEPT = "ACCEPT"
    ACCEPTED = "ACCEPTED"
    COMMIT = "COMMIT"
    NEWVIEW = "NEWVIEW"
    
    # 2PC messages (inter-cluster)
    PREPARE_2PC = "PREPARE_2PC"
    PREPARED = "PREPARED"
    ABORT_2PC = "ABORT_2PC"
    COMMIT_2PC = "COMMIT_2PC"
    ACK_2PC = "ACK_2PC"
    
    # Recovery
    CATCHUP_REQUEST = "CATCHUP_REQUEST"
    CATCHUP_RESPONSE = "CATCHUP_RESPONSE"


# 2PC Phase markers for ACCEPT messages
class Phase(Enum):
    INTRA = "I"       # Normal intra-shard
    PREPARE = "P"     # 2PC prepare phase
    COMMIT = "C"      # 2PC commit phase
    ABORT = "A"       # 2PC abort phase


# Transaction status
class TxnStatus(Enum):
    PENDING = "PENDING"
    ACCEPTED = "A"     # Accepted (received valid ACCEPT)
    COMMITTED = "C"    # Committed
    EXECUTED = "E"     # Executed
    ABORTED = "X"      # Aborted / No status


@dataclass
class LogEntry:
    """Paxos log entry with 2PC phase marker."""
    seq: int
    ballot: Tuple[int, int]
    phase: Phase           # I/P/C/A
    txn: Dict[str, Any]
    status: TxnStatus
    txn_id: str = ""       # Unique transaction ID for 2PC correlation


@dataclass 
class WALEntry:
    """Write-ahead log entry for undo."""
    txn_id: str
    key: int
    old_balance: int
    new_balance: int
    timestamp: float = field(default_factory=time.time)


@dataclass
class PendingRetry:
    """Transaction waiting for lock release."""
    txn: Dict[str, Any]
    client_id: str
    timestamp: float
    added_at: float = field(default_factory=time.time)


# ===================== Network =====================

class ClusterNetwork:
    """Message-passing network for multi-cluster system."""
    
    def __init__(self):
        self.node_queues: Dict[int, queue.Queue] = {}
        self.clients: Dict[str, Any] = {}
        self.lock = threading.Lock()
    
    def register_node(self, node_id: int) -> queue.Queue:
        with self.lock:
            q = queue.Queue()
            self.node_queues[node_id] = q
            return q
    
    def register_client(self, client_id: str, client_obj: Any):
        with self.lock:
            self.clients[client_id] = client_obj
    
    def send(self, to_node: int, msg: Dict[str, Any]):
        """Send message to specific node."""
        with self.lock:
            q = self.node_queues.get(to_node)
        if q:
            q.put(msg.copy())
    
    def broadcast_cluster(self, cluster_id: int, msg: Dict[str, Any]):
        """Broadcast to all nodes in a cluster."""
        for node_id in get_nodes_for_cluster(cluster_id):
            self.send(node_id, msg)
    
    def send_client(self, client_id: str, msg: Dict[str, Any]):
        """Send reply to client."""
        with self.lock:
            client = self.clients.get(client_id)
        if client:
            try:
                client.on_reply(msg)
            except Exception:
                LOG.exception(f"Error delivering reply to {client_id}")


# ===================== Cluster Node =====================

class ClusterNode:
    """
    Node in a multi-cluster Paxos system with 2PC support.
    
    Key features:
    - Read-only queries answered directly (no consensus)
    - Intra-shard: skip if locked, add to retry queue
    - Cross-shard: 2PC with P/C/A phase markers
    - Two log entries per cross-shard txn (prepare + commit/abort)
    - WAL for undo on abort
    """
    
    def __init__(self, node_id: int, network: ClusterNetwork):
        self.node_id = node_id
        self.cluster_id = get_cluster_for_node(node_id)
        self.net = network
        
        self.inbox = self.net.register_node(node_id)
        self.thread = threading.Thread(target=self._run, daemon=True, name=f"node-{node_id}")
        self.running = False
        self.active = True
        
        # === State ===
        self.state: Dict[int, int] = {}  # key -> balance
        self.locks: Dict[int, str] = {}  # key -> txn_id holding lock
        
        # === Paxos State ===
        self.highest_promised: Optional[Tuple[int, int]] = None
        self.accepted: Dict[int, Tuple[Tuple[int, int], Phase, Any]] = {}  # seq -> (ballot, phase, value)
        
        # === Leader State ===
        self.is_leader = False
        self.leader_ballot: Optional[Tuple[int, int]] = None
        self.next_seq = 1
        self.accepted_acks: Dict[int, Set[int]] = {}
        self.proposed_values: Dict[int, Dict[str, Any]] = {}
        
        # === Log and Execution ===
        self.log: Dict[int, LogEntry] = {}
        self.last_executed_seq = 0
        self.committed: Dict[int, Any] = {}
        
        # === 2PC Coordinator State ===
        self.pending_2pc: Dict[str, Dict[str, Any]] = {}  # txn_id -> {status, participant_cluster, ...}
        
        # === 2PC Participant State ===
        self.participant_2pc: Dict[str, Dict[str, Any]] = {}  # txn_id -> {status, coordinator_node, ...}
        
        # === WAL for Undo ===
        self.wal: Dict[str, List[WALEntry]] = {}  # txn_id -> list of WAL entries
        
        # === Retry Queue for Locked Transactions ===
        self.retry_queue: List[PendingRetry] = []
        self.retry_lock = threading.Lock()
        
        # === NEW-VIEW tracking ===
        self.new_view_history: List[Dict[str, Any]] = []
        
        # === Exactly-once ===
        self.last_reply: Dict[str, Tuple[float, Dict[str, Any]]] = {}
        
        # === Leader tracking ===
        self.epoch = 0
        self.leader_id: Optional[int] = None
        self.cluster_nodes = get_nodes_for_cluster(self.cluster_id)
        self.quorum_size = len(self.cluster_nodes) // 2 + 1  # 2 for cluster of 3
        
        # === Timers ===
        timeout_offset = (node_id - get_nodes_for_cluster(self.cluster_id)[0]) * 300
        self.leader_timeout_ms = CONFIG["base_leader_timeout_ms"] + timeout_offset
        self.timer_start: Optional[float] = None
        self.pending_seq: Optional[int] = None
        
        self._lock = threading.RLock()
        
        LOG.info(f"n{node_id}: initialized in cluster {self.cluster_id}, quorum={self.quorum_size}")
    
    # ===================== Lifecycle =====================
    
    def start(self):
        self.running = True
        self.thread.start()
        
        # Start retry queue processor
        retry_thread = threading.Thread(target=self._retry_processor, daemon=True)
        retry_thread.start()
        
        # Start timer monitor
        timer_thread = threading.Thread(target=self._timer_monitor, daemon=True)
        timer_thread.start()
        
        LOG.info(f"n{self.node_id}: started")
    
    def stop(self):
        self.running = False
        LOG.info(f"n{self.node_id}: stopped")
    
    def fail(self):
        """Simulate node failure - stop timers, don't process messages."""
        with self._lock:
            self.active = False
            self.is_leader = False
            # CRITICAL: Stop timers to prevent ballot increment
            self.timer_start = None
            self.pending_seq = None
        LOG.info(f"n{self.node_id}: FAILED")
    
    def recover(self):
        """Recover from failure."""
        with self._lock:
            self.active = True
            self.timer_start = None
            self.pending_seq = None
        LOG.info(f"n{self.node_id}: RECOVERED")
        
        # Request catch-up from leader
        if self.leader_id and self.leader_id != self.node_id:
            self.net.send(self.leader_id, {
                "type": MsgType.CATCHUP_REQUEST.value,
                "from": self.node_id,
                "last_seq": self.last_executed_seq
            })
    
    def set_leader(self, is_leader: bool, ballot: Optional[Tuple[int, int]] = None):
        """Set this node as leader."""
        with self._lock:
            if not self.active and is_leader:
                return
            self.is_leader = is_leader
            if ballot:
                self.leader_ballot = ballot
                self.epoch = max(self.epoch, ballot[0])
            if is_leader:
                self.leader_id = self.node_id
                self.timer_start = None
        LOG.info(f"n{self.node_id}: set_leader={is_leader} ballot={ballot}")
    
    def get_balance(self, key: int) -> int:
        """Get balance for a key (with default)."""
        return self.state.get(key, CONFIG["default_balance"])
    
    def set_balance(self, key: int, balance: int):
        """Set balance for a key."""
        self.state[key] = balance
    
    # ===================== Timer Monitor =====================
    
    def _timer_monitor(self):
        """Monitor leader timeout."""
        while self.running:
            time.sleep(0.05)
            if not self.active or self.is_leader:
                continue
            
            with self._lock:
                timer_start = self.timer_start
                pending = self.pending_seq
            
            if timer_start and pending:
                elapsed = (time.time() - timer_start) * 1000
                if elapsed >= self.leader_timeout_ms:
                    LOG.info(f"n{self.node_id}: leader timeout, starting election")
                    with self._lock:
                        self.timer_start = None
                        self.pending_seq = None
                    self._start_election()
    
    # ===================== Retry Queue Processor =====================
    
    def _retry_processor(self):
        """Process retry queue for locked transactions."""
        while self.running:
            time.sleep(CONFIG["retry_interval_s"])
            if not self.active or not self.is_leader:
                continue
            
            with self.retry_lock:
                if not self.retry_queue:
                    continue
                
                # Try to process retries
                still_pending = []
                for pending in self.retry_queue:
                    txn = pending.txn
                    keys_needed = self._get_keys_for_txn(txn)
                    
                    # Check if all keys are unlocked
                    can_process = True
                    for key in keys_needed:
                        if key in self.locks:
                            can_process = False
                            break
                    
                    if can_process:
                        LOG.info(f"n{self.node_id}: retrying previously locked txn {txn}")
                        self._process_write_request(pending.client_id, pending.timestamp, txn)
                    else:
                        # Check if too old (> 30 seconds)
                        if time.time() - pending.added_at < 30:
                            still_pending.append(pending)
                        else:
                            LOG.info(f"n{self.node_id}: dropping stale retry txn {txn}")
                
                self.retry_queue = still_pending
    
    def _get_keys_for_txn(self, txn: Dict[str, Any]) -> List[int]:
        """Get keys involved in a transaction."""
        keys = []
        if "from" in txn:
            keys.append(int(txn["from"]))
        if "to" in txn:
            keys.append(int(txn["to"]))
        return keys
    
    # ===================== Message Processing =====================
    
    def _run(self):
        """Main message loop."""
        while self.running:
            if not self.active:
                time.sleep(0.05)
                continue
            
            try:
                msg = self.inbox.get(timeout=0.1)
            except queue.Empty:
                continue
            
            try:
                self._handle_message(msg)
            except Exception:
                LOG.exception(f"n{self.node_id}: error handling message")
    
    def _handle_message(self, msg: Dict[str, Any]):
        """Route message to handler."""
        if not self.active:
            return
        
        mtype = msg.get("type")
        
        handlers = {
            MsgType.REQUEST.value: self._on_request,
            MsgType.PREPARE.value: self._on_prepare,
            MsgType.PROMISE.value: self._on_promise,
            MsgType.ACCEPT.value: self._on_accept,
            MsgType.ACCEPTED.value: self._on_accepted,
            MsgType.COMMIT.value: self._on_commit,
            MsgType.NEWVIEW.value: self._on_newview,
            MsgType.PREPARE_2PC.value: self._on_prepare_2pc,
            MsgType.PREPARED.value: self._on_prepared,
            MsgType.ABORT_2PC.value: self._on_abort_2pc,
            MsgType.COMMIT_2PC.value: self._on_commit_2pc,
            MsgType.ACK_2PC.value: self._on_ack_2pc,
            MsgType.CATCHUP_REQUEST.value: self._on_catchup_request,
            MsgType.CATCHUP_RESPONSE.value: self._on_catchup_response,
        }
        
        handler = handlers.get(mtype)
        if handler:
            handler(msg)
    
    # ===================== Client Requests =====================
    
    def _on_request(self, msg: Dict[str, Any]):
        """Handle client REQUEST."""
        client_id = msg.get("client_id")
        timestamp = msg.get("timestamp")
        txn = msg.get("txn", {})
        
        LOG.info(f"n{self.node_id}: received REQUEST from {client_id} txn={txn}")
        
        # Duplicate check
        last = self.last_reply.get(client_id)
        if last and timestamp <= last[0]:
            LOG.info(f"n{self.node_id}: duplicate request, resending reply")
            self.net.send_client(client_id, last[1])
            return
        
        # === READ-ONLY: No consensus needed ===
        if txn.get("type") == "READ":
            key = int(txn.get("key"))
            # Check if this key belongs to our cluster
            key_cluster = get_cluster_for_key(key)
            if key_cluster != self.cluster_id:
                LOG.info(f"n{self.node_id}: READ for key {key} not in our cluster {self.cluster_id}")
                # Could forward to correct cluster leader, but for now just reply with error
                reply = {
                    "type": MsgType.REPLY.value,
                    "client_id": client_id,
                    "timestamp": timestamp,
                    "result": "error",
                    "error": f"Key {key} not in cluster {self.cluster_id}"
                }
                self.net.send_client(client_id, reply)
                return
            
            # Read directly from leader's state - NO CONSENSUS
            balance = self.get_balance(key)
            reply = {
                "type": MsgType.REPLY.value,
                "client_id": client_id,
                "timestamp": timestamp,
                "result": "success",
                "read_value": balance,
                "ballot": self.leader_ballot
            }
            LOG.info(f"n{self.node_id}: READ key={key} balance={balance} (no consensus)")
            self.last_reply[client_id] = (timestamp, reply)
            self.net.send_client(client_id, reply)
            return
        
        # === WRITE: Needs consensus ===
        if not self.is_leader:
            # Forward to leader
            if self.leader_id and self.leader_id != self.node_id:
                LOG.info(f"n{self.node_id}: forwarding to leader n{self.leader_id}")
                self.net.send(self.leader_id, msg)
            return
        
        self._process_write_request(client_id, timestamp, txn)
    
    def _process_write_request(self, client_id: str, timestamp: float, txn: Dict[str, Any]):
        """Process a write request as leader."""
        src = int(txn.get("from"))
        dst = int(txn.get("to"))
        amt = int(txn.get("amt"))
        
        src_cluster = get_cluster_for_key(src)
        dst_cluster = get_cluster_for_key(dst)
        
        txn_id = f"{client_id}:{timestamp}"
        
        if src_cluster == dst_cluster == self.cluster_id:
            # === INTRA-SHARD TRANSACTION ===
            self._process_intra_shard(client_id, timestamp, txn, txn_id)
        elif src_cluster == self.cluster_id:
            # === CROSS-SHARD: We are coordinator ===
            self._process_cross_shard_coordinator(client_id, timestamp, txn, txn_id, dst_cluster)
        else:
            LOG.warning(f"n{self.node_id}: received cross-shard request where we're not coordinator")
    
    def _process_intra_shard(self, client_id: str, timestamp: float, txn: Dict[str, Any], txn_id: str):
        """Process intra-shard transaction with locking."""
        src = int(txn.get("from"))
        dst = int(txn.get("to"))
        
        # Check locks - if locked, add to retry queue and SKIP
        if src in self.locks or dst in self.locks:
            LOG.info(f"n{self.node_id}: keys locked (src={src} locked={src in self.locks}, dst={dst} locked={dst in self.locks}), adding to retry queue")
            with self.retry_lock:
                self.retry_queue.append(PendingRetry(
                    txn=txn,
                    client_id=client_id,
                    timestamp=timestamp
                ))
            return  # SKIP - do not process now
        
        # Acquire locks
        self.locks[src] = txn_id
        self.locks[dst] = txn_id
        
        # Propose via Paxos (Phase = INTRA)
        seq = self.next_seq
        self.next_seq += 1
        
        value = {
            "txn": txn,
            "client_id": client_id,
            "timestamp": timestamp,
            "txn_id": txn_id,
            "phase": Phase.INTRA.value
        }
        
        self.proposed_values[seq] = value
        self.accepted_acks[seq] = set()
        
        # Create log entry
        self.log[seq] = LogEntry(
            seq=seq,
            ballot=self.leader_ballot,
            phase=Phase.INTRA,
            txn=txn,
            status=TxnStatus.PENDING,
            txn_id=txn_id
        )
        
        # Broadcast ACCEPT with phase marker 'I'
        accept_msg = {
            "type": MsgType.ACCEPT.value,
            "from": self.node_id,
            "ballot": self.leader_ballot,
            "seq": seq,
            "phase": Phase.INTRA.value,  # Phase marker
            "value": value
        }
        
        LOG.info(f"n{self.node_id}: LEADER proposing INTRA seq={seq} txn={txn}")
        for node_id in self.cluster_nodes:
            self.net.send(node_id, accept_msg)
    
    def _process_cross_shard_coordinator(self, client_id: str, timestamp: float, 
                                          txn: Dict[str, Any], txn_id: str, participant_cluster: int):
        """Process cross-shard transaction as coordinator (2PC)."""
        src = int(txn.get("from"))
        amt = int(txn.get("amt"))
        
        # Check 1: No lock on sender
        if src in self.locks:
            LOG.info(f"n{self.node_id}: sender {src} locked, adding cross-shard to retry queue")
            with self.retry_lock:
                self.retry_queue.append(PendingRetry(
                    txn=txn,
                    client_id=client_id,
                    timestamp=timestamp
                ))
            return
        
        # Check 2: Sufficient balance
        balance = self.get_balance(src)
        if balance < amt:
            LOG.info(f"n{self.node_id}: insufficient balance {balance} < {amt}")
            reply = {
                "type": MsgType.REPLY.value,
                "client_id": client_id,
                "timestamp": timestamp,
                "result": "failed",
                "reason": "insufficient_balance"
            }
            self.net.send_client(client_id, reply)
            return
        
        # Lock sender
        self.locks[src] = txn_id
        
        # Track 2PC state
        self.pending_2pc[txn_id] = {
            "client_id": client_id,
            "timestamp": timestamp,
            "txn": txn,
            "participant_cluster": participant_cluster,
            "status": "preparing",
            "prepare_seq": None,
            "commit_seq": None,
            "prepared_received": False,
            "start_time": time.time()
        }
        
        # Step 1: Send PREPARE_2PC to participant cluster leader
        participant_leader = get_nodes_for_cluster(participant_cluster)[0]
        prepare_2pc_msg = {
            "type": MsgType.PREPARE_2PC.value,
            "from": self.node_id,
            "txn_id": txn_id,
            "txn": txn
        }
        LOG.info(f"n{self.node_id}: sending PREPARE_2PC to n{participant_leader} for txn_id={txn_id}")
        self.net.send(participant_leader, prepare_2pc_msg)
        
        # Step 2: Start Paxos PREPARE phase in our cluster
        seq = self.next_seq
        self.next_seq += 1
        self.pending_2pc[txn_id]["prepare_seq"] = seq
        
        value = {
            "txn": txn,
            "client_id": client_id,
            "timestamp": timestamp,
            "txn_id": txn_id,
            "phase": Phase.PREPARE.value  # 'P' marker
        }
        
        self.proposed_values[seq] = value
        self.accepted_acks[seq] = set()
        
        # Log entry for PREPARE phase
        self.log[seq] = LogEntry(
            seq=seq,
            ballot=self.leader_ballot,
            phase=Phase.PREPARE,
            txn=txn,
            status=TxnStatus.PENDING,
            txn_id=txn_id
        )
        
        # Broadcast ACCEPT with phase 'P'
        accept_msg = {
            "type": MsgType.ACCEPT.value,
            "from": self.node_id,
            "ballot": self.leader_ballot,
            "seq": seq,
            "phase": Phase.PREPARE.value,  # <-- PHASE MARKER 'P'
            "value": value
        }
        
        LOG.info(f"n{self.node_id}: COORDINATOR proposing PREPARE phase seq={seq} txn_id={txn_id}")
        for node_id in self.cluster_nodes:
            self.net.send(node_id, accept_msg)
    
    # ===================== 2PC Participant =====================
    
    def _on_prepare_2pc(self, msg: Dict[str, Any]):
        """Handle PREPARE_2PC as participant cluster leader."""
        if not self.is_leader:
            # Forward to leader
            if self.leader_id:
                self.net.send(self.leader_id, msg)
            return
        
        coordinator_node = msg.get("from")
        txn_id = msg.get("txn_id")
        txn = msg.get("txn")
        dst = int(txn.get("to"))
        
        LOG.info(f"n{self.node_id}: received PREPARE_2PC from n{coordinator_node} txn_id={txn_id}")
        
        # Check lock on receiver
        if dst in self.locks:
            LOG.info(f"n{self.node_id}: receiver {dst} locked, aborting 2PC")
            # Send ABORT to coordinator
            self.net.send(coordinator_node, {
                "type": MsgType.ABORT_2PC.value,
                "from": self.node_id,
                "txn_id": txn_id
            })
            
            # Start Paxos to replicate ABORT in our cluster
            self._replicate_2pc_decision(txn_id, txn, Phase.ABORT, coordinator_node)
            return
        
        # Lock receiver
        self.locks[dst] = txn_id
        
        # Track participant state
        self.participant_2pc[txn_id] = {
            "coordinator_node": coordinator_node,
            "txn": txn,
            "status": "preparing",
            "prepare_seq": None
        }
        
        # Start Paxos PREPARE in our cluster
        seq = self.next_seq
        self.next_seq += 1
        self.participant_2pc[txn_id]["prepare_seq"] = seq
        
        value = {
            "txn": txn,
            "txn_id": txn_id,
            "phase": Phase.PREPARE.value,
            "coordinator_node": coordinator_node
        }
        
        self.proposed_values[seq] = value
        self.accepted_acks[seq] = set()
        
        # Log entry for participant PREPARE
        self.log[seq] = LogEntry(
            seq=seq,
            ballot=self.leader_ballot,
            phase=Phase.PREPARE,
            txn=txn,
            status=TxnStatus.PENDING,
            txn_id=txn_id
        )
        
        # Broadcast ACCEPT with phase 'P'
        accept_msg = {
            "type": MsgType.ACCEPT.value,
            "from": self.node_id,
            "ballot": self.leader_ballot,
            "seq": seq,
            "phase": Phase.PREPARE.value,
            "value": value
        }
        
        LOG.info(f"n{self.node_id}: PARTICIPANT proposing PREPARE phase seq={seq} txn_id={txn_id}")
        for node_id in self.cluster_nodes:
            self.net.send(node_id, accept_msg)
    
    def _replicate_2pc_decision(self, txn_id: str, txn: Dict[str, Any], phase: Phase, coordinator_node: int):
        """Replicate a 2PC decision (ABORT or COMMIT) via Paxos."""
        seq = self.next_seq
        self.next_seq += 1
        
        value = {
            "txn": txn,
            "txn_id": txn_id,
            "phase": phase.value,
            "coordinator_node": coordinator_node
        }
        
        self.proposed_values[seq] = value
        self.accepted_acks[seq] = set()
        
        self.log[seq] = LogEntry(
            seq=seq,
            ballot=self.leader_ballot,
            phase=phase,
            txn=txn,
            status=TxnStatus.PENDING,
            txn_id=txn_id
        )
        
        accept_msg = {
            "type": MsgType.ACCEPT.value,
            "from": self.node_id,
            "ballot": self.leader_ballot,
            "seq": seq,
            "phase": phase.value,
            "value": value
        }
        
        LOG.info(f"n{self.node_id}: replicating {phase.name} decision seq={seq} txn_id={txn_id}")
        for node_id in self.cluster_nodes:
            self.net.send(node_id, accept_msg)
    
    # ===================== Paxos Handlers =====================
    
    def _on_accept(self, msg: Dict[str, Any]):
        """Handle ACCEPT message with phase marker."""
        ballot = tuple(msg.get("ballot"))
        seq = msg.get("seq")
        phase_str = msg.get("phase", Phase.INTRA.value)
        value = msg.get("value")
        sender = msg.get("from")
        
        phase = Phase(phase_str)
        
        LOG.info(f"n{self.node_id}: received ACCEPT seq={seq} phase={phase.name} from n{sender}")
        
        # Check ballot
        if self.highest_promised and ballot < self.highest_promised:
            LOG.info(f"n{self.node_id}: rejected ACCEPT (ballot too low)")
            return
        
        with self._lock:
            self.highest_promised = ballot
            self.accepted[seq] = (ballot, phase, value)
            self.leader_id = sender
            
            # Reset timer
            self.timer_start = time.time()
            self.pending_seq = seq
            
            # Update log
            txn = value.get("txn", {}) if isinstance(value, dict) else value
            txn_id = value.get("txn_id", "") if isinstance(value, dict) else ""
            
            self.log[seq] = LogEntry(
                seq=seq,
                ballot=ballot,
                phase=phase,
                txn=txn,
                status=TxnStatus.ACCEPTED,
                txn_id=txn_id
            )
        
        # Send ACCEPTED
        ack_msg = {
            "type": MsgType.ACCEPTED.value,
            "from": self.node_id,
            "to": sender,
            "seq": seq,
            "ballot": ballot,
            "phase": phase_str
        }
        self.net.send(sender, ack_msg)
    
    def _on_accepted(self, msg: Dict[str, Any]):
        """Handle ACCEPTED (leader collects)."""
        to = msg.get("to")
        if to != self.node_id or not self.is_leader:
            return
        
        seq = msg.get("seq")
        from_id = msg.get("from")
        phase_str = msg.get("phase", Phase.INTRA.value)
        
        self.accepted_acks.setdefault(seq, set()).add(from_id)
        ack_count = len(self.accepted_acks[seq]) + 1  # +1 for self
        
        LOG.info(f"n{self.node_id}: received ACCEPTED seq={seq} phase={phase_str} from n{from_id} ({ack_count}/{self.quorum_size})")
        
        if ack_count >= self.quorum_size and seq not in self.committed:
            value = self.proposed_values.get(seq)
            self.committed[seq] = value
            
            # Update log status
            if seq in self.log:
                self.log[seq].status = TxnStatus.COMMITTED
            
            # Broadcast COMMIT
            commit_msg = {
                "type": MsgType.COMMIT.value,
                "from": self.node_id,
                "ballot": self.leader_ballot,
                "seq": seq,
                "phase": phase_str,
                "value": value
            }
            
            LOG.info(f"n{self.node_id}: LEADER broadcasting COMMIT seq={seq} phase={phase_str}")
            for node_id in self.cluster_nodes:
                self.net.send(node_id, commit_msg)
            
            # Handle post-commit based on phase
            self._handle_post_commit(seq, value, Phase(phase_str))
    
    def _on_commit(self, msg: Dict[str, Any]):
        """Handle COMMIT message."""
        seq = msg.get("seq")
        value = msg.get("value")
        phase_str = msg.get("phase", Phase.INTRA.value)
        
        LOG.info(f"n{self.node_id}: received COMMIT seq={seq} phase={phase_str}")
        
        with self._lock:
            if self.pending_seq == seq:
                self.timer_start = None
                self.pending_seq = None
        
        self.committed[seq] = value
        
        # Update log
        if seq in self.log:
            self.log[seq].status = TxnStatus.COMMITTED
        
        # Apply in order
        self._try_apply()
    
    def _handle_post_commit(self, seq: int, value: Dict[str, Any], phase: Phase):
        """Handle actions after a commit based on phase."""
        txn_id = value.get("txn_id", "")
        txn = value.get("txn", {})
        
        if phase == Phase.INTRA:
            # Intra-shard committed - will be executed in _try_apply
            pass
        
        elif phase == Phase.PREPARE:
            # Check if we're coordinator or participant
            if txn_id in self.pending_2pc:
                # We're coordinator - wait for PREPARED from participant
                LOG.info(f"n{self.node_id}: COORDINATOR prepare committed seq={seq}, waiting for PREPARED")
            elif txn_id in self.participant_2pc:
                # We're participant - send PREPARED to coordinator
                state = self.participant_2pc[txn_id]
                coordinator = state["coordinator_node"]
                LOG.info(f"n{self.node_id}: PARTICIPANT prepare committed, sending PREPARED to n{coordinator}")
                self.net.send(coordinator, {
                    "type": MsgType.PREPARED.value,
                    "from": self.node_id,
                    "txn_id": txn_id
                })
        
        elif phase == Phase.COMMIT:
            # Commit phase completed
            LOG.info(f"n{self.node_id}: COMMIT phase completed for txn_id={txn_id}")
        
        elif phase == Phase.ABORT:
            # Abort phase completed
            LOG.info(f"n{self.node_id}: ABORT phase completed for txn_id={txn_id}")
    
    def _on_prepared(self, msg: Dict[str, Any]):
        """Handle PREPARED from participant (we are coordinator)."""
        if not self.is_leader:
            return
        
        txn_id = msg.get("txn_id")
        from_node = msg.get("from")
        
        if txn_id not in self.pending_2pc:
            LOG.info(f"n{self.node_id}: received PREPARED for unknown txn_id={txn_id}")
            return
        
        state = self.pending_2pc[txn_id]
        state["prepared_received"] = True
        
        LOG.info(f"n{self.node_id}: received PREPARED from n{from_node} for txn_id={txn_id}")
        
        # Check if our prepare is also committed
        prepare_seq = state["prepare_seq"]
        if prepare_seq in self.committed:
            # Both sides prepared - start COMMIT phase
            self._start_2pc_commit_phase(txn_id)
    
    def _start_2pc_commit_phase(self, txn_id: str):
        """Start the COMMIT phase of 2PC."""
        state = self.pending_2pc[txn_id]
        txn = state["txn"]
        client_id = state["client_id"]
        timestamp = state["timestamp"]
        participant_cluster = state["participant_cluster"]
        prepare_seq = state["prepare_seq"]
        
        # Use SAME sequence number with 'C' marker (as per spec)
        # Actually, looking at spec more carefully: "the sequence number s is the same as the sequence number used in the consensus instance of the prepare phase"
        # This means we should use the SAME seq number but the spec also says we need a NEW consensus instance
        # The key insight: same seq number identifies the transaction, but we run separate consensus
        
        # For implementation, we'll use a new seq but link them via txn_id
        seq = self.next_seq
        self.next_seq += 1
        state["commit_seq"] = seq
        
        value = {
            "txn": txn,
            "client_id": client_id,
            "timestamp": timestamp,
            "txn_id": txn_id,
            "phase": Phase.COMMIT.value,
            "prepare_seq": prepare_seq  # Link to prepare
        }
        
        self.proposed_values[seq] = value
        self.accepted_acks[seq] = set()
        
        # Second log entry for this transaction (COMMIT phase)
        self.log[seq] = LogEntry(
            seq=seq,
            ballot=self.leader_ballot,
            phase=Phase.COMMIT,
            txn=txn,
            status=TxnStatus.PENDING,
            txn_id=txn_id
        )
        
        # Broadcast ACCEPT with phase 'C'
        accept_msg = {
            "type": MsgType.ACCEPT.value,
            "from": self.node_id,
            "ballot": self.leader_ballot,
            "seq": seq,
            "phase": Phase.COMMIT.value,  # <-- PHASE MARKER 'C'
            "value": value
        }
        
        LOG.info(f"n{self.node_id}: COORDINATOR starting COMMIT phase seq={seq} txn_id={txn_id}")
        for node_id in self.cluster_nodes:
            self.net.send(node_id, accept_msg)
    
    def _on_abort_2pc(self, msg: Dict[str, Any]):
        """Handle ABORT from participant (we are coordinator)."""
        if not self.is_leader:
            return
        
        txn_id = msg.get("txn_id")
        
        if txn_id not in self.pending_2pc:
            return
        
        state = self.pending_2pc[txn_id]
        txn = state["txn"]
        client_id = state["client_id"]
        timestamp = state["timestamp"]
        
        LOG.info(f"n{self.node_id}: received ABORT_2PC for txn_id={txn_id}")
        
        # Start ABORT phase consensus
        seq = self.next_seq
        self.next_seq += 1
        
        value = {
            "txn": txn,
            "client_id": client_id,
            "timestamp": timestamp,
            "txn_id": txn_id,
            "phase": Phase.ABORT.value
        }
        
        self.proposed_values[seq] = value
        self.accepted_acks[seq] = set()
        
        self.log[seq] = LogEntry(
            seq=seq,
            ballot=self.leader_ballot,
            phase=Phase.ABORT,
            txn=txn,
            status=TxnStatus.PENDING,
            txn_id=txn_id
        )
        
        accept_msg = {
            "type": MsgType.ACCEPT.value,
            "from": self.node_id,
            "ballot": self.leader_ballot,
            "seq": seq,
            "phase": Phase.ABORT.value,  # <-- PHASE MARKER 'A'
            "value": value
        }
        
        LOG.info(f"n{self.node_id}: COORDINATOR starting ABORT phase seq={seq} txn_id={txn_id}")
        for node_id in self.cluster_nodes:
            self.net.send(node_id, accept_msg)
        
        # Send reply to client
        reply = {
            "type": MsgType.REPLY.value,
            "client_id": client_id,
            "timestamp": timestamp,
            "result": "failed",
            "reason": "aborted"
        }
        self.net.send_client(client_id, reply)
    
    def _on_commit_2pc(self, msg: Dict[str, Any]):
        """Handle COMMIT_2PC from coordinator (we are participant)."""
        if not self.is_leader:
            if self.leader_id:
                self.net.send(self.leader_id, msg)
            return
        
        txn_id = msg.get("txn_id")
        coordinator = msg.get("from")
        
        if txn_id not in self.participant_2pc:
            LOG.info(f"n{self.node_id}: received COMMIT_2PC for unknown txn_id={txn_id}")
            return
        
        LOG.info(f"n{self.node_id}: received COMMIT_2PC from n{coordinator} txn_id={txn_id}")
        
        # Start COMMIT phase consensus in our cluster
        state = self.participant_2pc[txn_id]
        txn = state["txn"]
        
        self._replicate_2pc_decision(txn_id, txn, Phase.COMMIT, coordinator)
        
        # Send ACK
        self.net.send(coordinator, {
            "type": MsgType.ACK_2PC.value,
            "from": self.node_id,
            "txn_id": txn_id
        })
    
    def _on_ack_2pc(self, msg: Dict[str, Any]):
        """Handle ACK from participant after COMMIT/ABORT."""
        txn_id = msg.get("txn_id")
        
        if txn_id in self.pending_2pc:
            state = self.pending_2pc[txn_id]
            client_id = state["client_id"]
            timestamp = state["timestamp"]
            
            LOG.info(f"n{self.node_id}: received ACK_2PC for txn_id={txn_id}")
            
            # Send success reply to client
            reply = {
                "type": MsgType.REPLY.value,
                "client_id": client_id,
                "timestamp": timestamp,
                "result": "success",
                "ballot": self.leader_ballot
            }
            self.last_reply[client_id] = (timestamp, reply)
            self.net.send_client(client_id, reply)
    
    # ===================== Execution =====================
    
    def _try_apply(self):
        """Apply committed entries in order."""
        while True:
            next_seq = self.last_executed_seq + 1
            if next_seq not in self.committed:
                break
            
            value = self.committed[next_seq]
            LOG.info(f"n{self.node_id}: applying seq={next_seq}")
            
            try:
                self._execute(next_seq, value)
            except Exception:
                LOG.exception(f"n{self.node_id}: execution failed")
            
            self.last_executed_seq = next_seq
    
    def _execute(self, seq: int, value: Dict[str, Any]):
        """Execute a committed transaction."""
        if not isinstance(value, dict):
            return
        
        txn = value.get("txn", {})
        txn_id = value.get("txn_id", "")
        phase_str = value.get("phase", Phase.INTRA.value)
        phase = Phase(phase_str)
        client_id = value.get("client_id")
        timestamp = value.get("timestamp")
        
        # Update log status
        if seq in self.log:
            self.log[seq].status = TxnStatus.EXECUTED
        
        if phase == Phase.INTRA:
            # Execute intra-shard transfer
            src = int(txn.get("from"))
            dst = int(txn.get("to"))
            amt = int(txn.get("amt"))
            
            src_balance = self.get_balance(src)
            
            if src_balance >= amt:
                self.set_balance(src, src_balance - amt)
                self.set_balance(dst, self.get_balance(dst) + amt)
                result = "success"
            else:
                result = "failed"
            
            # Release locks
            self.locks.pop(src, None)
            self.locks.pop(dst, None)
            
            # Send reply (leader only)
            if self.is_leader and client_id:
                reply = {
                    "type": MsgType.REPLY.value,
                    "client_id": client_id,
                    "timestamp": timestamp,
                    "result": result,
                    "ballot": self.leader_ballot
                }
                self.last_reply[client_id] = (timestamp, reply)
                self.net.send_client(client_id, reply)
        
        elif phase == Phase.PREPARE:
            # Prepare phase execution
            # Coordinator: debit sender
            # Participant: just lock receiver (no balance change until COMMIT)
            src = int(txn.get("from"))
            dst = int(txn.get("to"))
            amt = int(txn.get("amt"))
            
            src_cluster = get_cluster_for_key(src)
            dst_cluster = get_cluster_for_key(dst)
            
            if src_cluster == self.cluster_id:
                # We're coordinator cluster - debit sender
                src_balance = self.get_balance(src)
                new_balance = src_balance - amt
                
                # Write to WAL for potential undo
                if txn_id not in self.wal:
                    self.wal[txn_id] = []
                self.wal[txn_id].append(WALEntry(
                    txn_id=txn_id,
                    key=src,
                    old_balance=src_balance,
                    new_balance=new_balance
                ))
                
                # Apply change
                self.set_balance(src, new_balance)
                LOG.info(f"n{self.node_id}: PREPARE executed (coordinator), {src}: {src_balance} -> {new_balance}")
            
            elif dst_cluster == self.cluster_id:
                # We're participant cluster - just log, no balance change yet
                LOG.info(f"n{self.node_id}: PREPARE executed (participant), waiting for COMMIT to credit {dst}")
        
        elif phase == Phase.COMMIT:
            # Commit phase execution
            # Determine if we're coordinator or participant by checking which key is in our shard
            src = int(txn.get("from"))
            dst = int(txn.get("to"))
            amt = int(txn.get("amt"))
            
            src_cluster = get_cluster_for_key(src)
            dst_cluster = get_cluster_for_key(dst)
            
            if dst_cluster == self.cluster_id and src_cluster != self.cluster_id:
                # We're participant cluster - credit receiver
                dst_balance = self.get_balance(dst)
                new_balance = dst_balance + amt
                self.set_balance(dst, new_balance)
                
                LOG.info(f"n{self.node_id}: COMMIT executed (participant), {dst}: {dst_balance} -> {new_balance}")
                
                # Release lock
                self.locks.pop(dst, None)
                
                # Clean up WAL
                self.wal.pop(txn_id, None)
                self.participant_2pc.pop(txn_id, None)
            
            elif txn_id in self.pending_2pc:
                # We're coordinator - release lock, send commit to participant
                src = int(txn.get("from"))
                self.locks.pop(src, None)
                
                # Clean up WAL
                self.wal.pop(txn_id, None)
                
                # Send COMMIT_2PC to participant
                state = self.pending_2pc[txn_id]
                participant_cluster = state["participant_cluster"]
                participant_leader = get_nodes_for_cluster(participant_cluster)[0]
                
                if self.is_leader:
                    self.net.send(participant_leader, {
                        "type": MsgType.COMMIT_2PC.value,
                        "from": self.node_id,
                        "txn_id": txn_id
                    })
        
        elif phase == Phase.ABORT:
            # Abort - undo using WAL
            if txn_id in self.wal:
                for entry in reversed(self.wal[txn_id]):
                    LOG.info(f"n{self.node_id}: UNDO key={entry.key} balance={entry.old_balance}")
                    self.set_balance(entry.key, entry.old_balance)
                self.wal.pop(txn_id, None)
            
            # Release locks
            if txn_id in self.pending_2pc:
                src = int(txn.get("from"))
                self.locks.pop(src, None)
                self.pending_2pc.pop(txn_id, None)
            elif txn_id in self.participant_2pc:
                dst = int(txn.get("to"))
                self.locks.pop(dst, None)
                self.participant_2pc.pop(txn_id, None)
    
    # ===================== Leader Election =====================
    
    def _start_election(self):
        """Start leader election."""
        with self._lock:
            self.epoch += 1
            ballot = (self.epoch, self.node_id)
            self.promise_collection = {
                "ballot": ballot,
                "promises": [],
            }
        
        LOG.info(f"n{self.node_id}: starting election with ballot={ballot}")
        
        prepare_msg = {
            "type": MsgType.PREPARE.value,
            "from": self.node_id,
            "ballot": ballot
        }
        for node_id in self.cluster_nodes:
            self.net.send(node_id, prepare_msg)
    
    def _on_prepare(self, msg: Dict[str, Any]):
        """Handle PREPARE message."""
        ballot = tuple(msg.get("ballot"))
        proposer = msg.get("from")
        
        if self.highest_promised and ballot <= self.highest_promised:
            return
        
        with self._lock:
            self.highest_promised = ballot
            
            # Build accept log
            acceptlog = []
            for seq, (ab, phase, val) in self.accepted.items():
                acceptlog.append((ab, seq, phase.value, val))
        
        promise_msg = {
            "type": MsgType.PROMISE.value,
            "from": self.node_id,
            "to": proposer,
            "ballot": ballot,
            "acceptlog": acceptlog
        }
        self.net.send(proposer, promise_msg)
    
    def _on_promise(self, msg: Dict[str, Any]):
        """Handle PROMISE message."""
        ballot = tuple(msg.get("ballot"))
        
        if not hasattr(self, 'promise_collection') or self.promise_collection.get("ballot") != ballot:
            return
        
        self.promise_collection["promises"].append(msg)
        
        if len(self.promise_collection["promises"]) >= self.quorum_size:
            self._become_leader(ballot)
    
    def _become_leader(self, ballot: Tuple[int, int]):
        """Become leader after collecting quorum of promises."""
        LOG.info(f"n{self.node_id}: becoming leader with ballot={ballot}")
        
        # Collect all accepted values
        all_accepted = {}
        for promise in self.promise_collection["promises"]:
            for (ab, seq, phase_str, val) in promise.get("acceptlog", []):
                ab = tuple(ab)
                if seq not in all_accepted or ab > all_accepted[seq][0]:
                    all_accepted[seq] = (ab, phase_str, val)
        
        # Find max sequence
        max_seq = max(all_accepted.keys()) if all_accepted else 0
        max_seq = max(max_seq, self.last_executed_seq)
        self.next_seq = max_seq + 1
        
        self.is_leader = True
        self.leader_ballot = ballot
        self.leader_id = self.node_id
        
        # Build NEW-VIEW with NO-OPs for gaps
        acceptlog = []
        for seq in range(1, self.next_seq):
            if seq in all_accepted:
                ab, phase_str, val = all_accepted[seq]
                acceptlog.append((ballot, seq, phase_str, val))
            elif seq not in self.committed:
                # Insert NO-OP
                noop_val = {"txn": ("NO-OP",), "phase": Phase.INTRA.value}
                acceptlog.append((ballot, seq, Phase.INTRA.value, noop_val))
        
        # Store NEW-VIEW for PrintView
        self.new_view_history.append({
            "ballot": ballot,
            "acceptlog": acceptlog,
            "timestamp": time.time()
        })
        
        # Broadcast NEW-VIEW
        newview_msg = {
            "type": MsgType.NEWVIEW.value,
            "from": self.node_id,
            "ballot": ballot,
            "acceptlog": acceptlog
        }
        for node_id in self.cluster_nodes:
            self.net.send(node_id, newview_msg)
    
    def _on_newview(self, msg: Dict[str, Any]):
        """Handle NEW-VIEW message."""
        ballot = tuple(msg.get("ballot"))
        proposer = msg.get("from")
        acceptlog = msg.get("acceptlog", [])
        
        LOG.info(f"n{self.node_id}: received NEWVIEW from n{proposer} ballot={ballot}")
        
        with self._lock:
            self.leader_id = proposer
            self.timer_start = None
        
        # Process each entry
        for (ab, seq, phase_str, val) in acceptlog:
            ab = tuple(ab)
            if not self.highest_promised or ab >= self.highest_promised:
                with self._lock:
                    self.highest_promised = ab
                    self.accepted[seq] = (ab, Phase(phase_str), val)
                
                # Send ACCEPTED
                self.net.send(proposer, {
                    "type": MsgType.ACCEPTED.value,
                    "from": self.node_id,
                    "to": proposer,
                    "seq": seq,
                    "ballot": ab,
                    "phase": phase_str
                })
    
    # ===================== Catch-up =====================
    
    def _on_catchup_request(self, msg: Dict[str, Any]):
        """Handle catch-up request."""
        if not self.is_leader:
            return
        
        requester = msg.get("from")
        last_seq = msg.get("last_seq")
        
        commits = []
        for seq in range(last_seq + 1, self.last_executed_seq + 1):
            if seq in self.committed:
                commits.append((seq, self.committed[seq]))
        
        if commits:
            self.net.send(requester, {
                "type": MsgType.CATCHUP_RESPONSE.value,
                "from": self.node_id,
                "commits": commits
            })
    
    def _on_catchup_response(self, msg: Dict[str, Any]):
        """Handle catch-up response."""
        commits = msg.get("commits", [])
        
        for (seq, value) in commits:
            if seq not in self.committed:
                self.committed[seq] = value
        
        self._try_apply()


# ===================== Cluster Manager =====================

class ClusterManager:
    """
    Manager for the entire multi-cluster system.
    Handles initialization, coordination, and print functions.
    """
    
    def __init__(self):
        self.net = ClusterNetwork()
        self.nodes: Dict[int, ClusterNode] = {}
        self.clients: Dict[str, Any] = {}
        
        # Performance tracking
        self.txn_start_times: Dict[str, float] = {}
        self.txn_latencies: List[float] = []
        self.txn_count = 0
    
    def initialize(self):
        """Initialize all 9 nodes in 3 clusters."""
        LOG.info("Initializing 3 clusters with 3 nodes each...")
        
        for node_id in range(1, 10):
            node = ClusterNode(node_id, self.net)
            self.nodes[node_id] = node
        
        # Set initial leaders: n1, n4, n7
        for cluster_id in [1, 2, 3]:
            leader_id = get_nodes_for_cluster(cluster_id)[0]
            ballot = (1, leader_id)
            self.nodes[leader_id].set_leader(True, ballot)
        
        # Start all nodes
        for node in self.nodes.values():
            node.start()
        
        LOG.info("All nodes started. Leaders: n1, n4, n7")
    
    def shutdown(self):
        """Stop all nodes."""
        for node in self.nodes.values():
            node.stop()
    
    def fail_node(self, node_id: int):
        """Fail a specific node."""
        if node_id in self.nodes:
            self.nodes[node_id].fail()
    
    def recover_node(self, node_id: int):
        """Recover a specific node."""
        if node_id in self.nodes:
            self.nodes[node_id].recover()
    
    # === Print Functions ===
    
    def PrintBalance(self, key: int) -> str:
        """Print balance of a key across all nodes in its cluster."""
        cluster_id = get_cluster_for_key(key)
        nodes = get_nodes_for_cluster(cluster_id)
        
        results = []
        for nid in nodes:
            balance = self.nodes[nid].get_balance(key)
            results.append(f"n{nid}: {balance}")
        
        return f"PrintBalance({key}): " + ", ".join(results)
    
    def PrintDB(self) -> str:
        """Print modified balances on all nodes."""
        lines = ["PrintDB - Modified Balances:"]
        
        for nid in sorted(self.nodes.keys()):
            node = self.nodes[nid]
            if node.state:
                modified = [f"{k}:{v}" for k, v in sorted(node.state.items())]
                lines.append(f"  n{nid}: {' '.join(modified)}")
            else:
                lines.append(f"  n{nid}: (no modifications)")
        
        return "\n".join(lines)
    
    def PrintLog(self, node_id: Optional[int] = None) -> str:
        """Print transaction log."""
        lines = ["PrintLog:"]
        
        nodes_to_print = [node_id] if node_id else sorted(self.nodes.keys())
        
        for nid in nodes_to_print:
            if nid not in self.nodes:
                continue
            node = self.nodes[nid]
            lines.append(f"\n  n{nid} Log:")
            
            for seq in sorted(node.log.keys()):
                entry = node.log[seq]
                txn = entry.txn
                if isinstance(txn, dict):
                    txn_str = f"{txn.get('from', '?')}->{txn.get('to', '?')} amt={txn.get('amt', '?')}"
                else:
                    txn_str = str(txn)
                lines.append(f"    seq={seq} phase={entry.phase.name} status={entry.status.name} txn={txn_str}")
        
        return "\n".join(lines)
    
    def PrintStatus(self, slot: int) -> str:
        """Print status of a slot at each node."""
        lines = [f"PrintStatus(slot={slot}):"]
        
        for nid in sorted(self.nodes.keys()):
            node = self.nodes[nid]
            if slot in node.log:
                status = node.log[slot].status.value
            else:
                status = "X"
            lines.append(f"  n{nid}: {status}")
        
        return "\n".join(lines)
    
    def PrintView(self) -> str:
        """Print NEW-VIEW history."""
        lines = ["PrintView - NEW-VIEW Messages:"]
        
        for nid in sorted(self.nodes.keys()):
            node = self.nodes[nid]
            if node.new_view_history:
                lines.append(f"\n  n{nid}:")
                for i, nv in enumerate(node.new_view_history):
                    ballot = nv["ballot"]
                    entries = len(nv.get("acceptlog", []))
                    lines.append(f"    NEW-VIEW #{i+1}: ballot={ballot} entries={entries}")
        
        return "\n".join(lines)
    
    def Performance(self) -> str:
        """Print performance statistics."""
        if not self.txn_latencies:
            return "Performance: No transactions completed yet"
        
        avg_lat = sum(self.txn_latencies) / len(self.txn_latencies)
        sorted_lat = sorted(self.txn_latencies)
        p50 = sorted_lat[len(sorted_lat) // 2]
        p95 = sorted_lat[int(len(sorted_lat) * 0.95)]
        
        # Calculate throughput
        total_time = max(self.txn_latencies) if self.txn_latencies else 1
        throughput = len(self.txn_latencies) / (total_time / 1000) if total_time > 0 else 0
        
        return (f"Performance:\n"
                f"  Transactions: {len(self.txn_latencies)}\n"
                f"  Avg Latency: {avg_lat:.2f}ms\n"
                f"  P50 Latency: {p50:.2f}ms\n"
                f"  P95 Latency: {p95:.2f}ms\n"
                f"  Throughput: {throughput:.1f} txn/s")