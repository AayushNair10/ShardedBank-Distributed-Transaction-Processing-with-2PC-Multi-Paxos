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


# Configuration
CONFIG = {
    "num_clusters": 3,
    "nodes_per_cluster": 3,
    "total_data_items": 9000,
    "default_balance": 10,
    "base_leader_timeout_ms": 1000,
    "election_window_s": 4.0,
    "client_timeout_ms": 2000,
    "retry_interval_s": 0.5,  # retry queue interval
    "2pc_timeout_s": 5.0,     # 2PC coordinator timeout
}


# Shard mapping: cluster_id -> (start_key, end_key)
SHARD_MAP = {
    1: (1, 3000),
    2: (3001, 6000),
    3: (6001, 9000),
}


# Return cluster ID (1..3) for a key
def get_cluster_for_key(key: int) -> int:
    for cluster_id, (start, end) in SHARD_MAP.items():
        if start <= key <= end:
            return cluster_id
    raise ValueError(f"Key {key} not in any shard")


# Return node ids for a cluster (3 nodes per cluster)
def get_nodes_for_cluster(cluster_id: int) -> List[int]:
    base = (cluster_id - 1) * 3 + 1
    return [base, base + 1, base + 2]


# Return cluster id for a node id
def get_cluster_for_node(node_id: int) -> int:
    return (node_id - 1) // 3 + 1


# Message types
class MsgType(Enum):
    REQUEST = "REQUEST"
    REPLY = "REPLY"
    PREPARE = "PREPARE"
    PROMISE = "PROMISE"
    ACCEPT = "ACCEPT"
    ACCEPTED = "ACCEPTED"
    COMMIT = "COMMIT"
    NEWVIEW = "NEWVIEW"
    PREPARE_2PC = "PREPARE_2PC"
    PREPARED = "PREPARED"
    ABORT_2PC = "ABORT_2PC"
    COMMIT_2PC = "COMMIT_2PC"
    ACK_2PC = "ACK_2PC"
    CATCHUP_REQUEST = "CATCHUP_REQUEST"
    CATCHUP_RESPONSE = "CATCHUP_RESPONSE"


# 2PC phase markers
class Phase(Enum):
    INTRA = "I"    # intra-shard
    PREPARE = "P"  # 2PC prepare
    COMMIT = "C"   # 2PC commit
    ABORT = "A"    # 2PC abort


# Transaction status
class TxnStatus(Enum):
    PENDING = "PENDING"
    ACCEPTED = "A"
    COMMITTED = "C"
    EXECUTED = "E"
    ABORTED = "X"


# Log entry for Paxos with 2PC info
@dataclass
class LogEntry:
    seq: int
    ballot: Tuple[int, int]
    phase: Phase
    txn: Dict[str, Any]
    status: TxnStatus
    txn_id: str = ""


# WAL entry for undo operations
@dataclass
class WALEntry:
    txn_id: str
    key: int
    old_balance: int
    new_balance: int
    timestamp: float = field(default_factory=time.time)


# Pending retry item for locked txns
@dataclass
class PendingRetry:
    txn: Dict[str, Any]
    client_id: str
    timestamp: float
    added_at: float = field(default_factory=time.time)


# Network for nodes and clients
class ClusterNetwork:
    # initialize network state
    def __init__(self):
        self.node_queues: Dict[int, queue.Queue] = {}
        self.clients: Dict[str, Any] = {}
        self.lock = threading.Lock()

    # register a node and return its queue
    def register_node(self, node_id: int) -> queue.Queue:
        with self.lock:
            q = queue.Queue()
            self.node_queues[node_id] = q
            return q

    # register a client object
    def register_client(self, client_id: str, client_obj: Any):
        with self.lock:
            self.clients[client_id] = client_obj

    # send to a specific node
    def send(self, to_node: int, msg: Dict[str, Any]):
        with self.lock:
            q = self.node_queues.get(to_node)
        if q:
            q.put(msg.copy())

    # broadcast to all nodes in a cluster
    def broadcast_cluster(self, cluster_id: int, msg: Dict[str, Any]):
        for node_id in get_nodes_for_cluster(cluster_id):
            self.send(node_id, msg)

    # deliver reply to client
    def send_client(self, client_id: str, msg: Dict[str, Any]):
        with self.lock:
            client = self.clients.get(client_id)
        if client:
            try:
                client.on_reply(msg)
            except Exception:
                LOG.exception(f"Error delivering reply to {client_id}")


# Node in the multi-cluster Paxos system with 2PC support
class ClusterNode:
    def __init__(self, node_id: int, network: ClusterNetwork):
        self.node_id = node_id
        self.cluster_id = get_cluster_for_node(node_id)
        self.net = network

        self.inbox = self.net.register_node(node_id)
        self.thread = threading.Thread(target=self._run, daemon=True, name=f"node-{node_id}")
        self.running = False
        self.active = True

        # state and locks
        self.state: Dict[int, int] = {}
        self.locks: Dict[int, str] = {}

        # Paxos state
        self.highest_promised: Optional[Tuple[int, int]] = None
        self.accepted: Dict[int, Tuple[Tuple[int, int], Phase, Any]] = {}

        # leader state
        self.is_leader = False
        self.leader_ballot: Optional[Tuple[int, int]] = None
        self.next_seq = 1
        self.accepted_acks: Dict[int, Set[int]] = {}
        self.proposed_values: Dict[int, Dict[str, Any]] = {}

        # log and execution
        self.log: Dict[int, LogEntry] = {}
        self.last_executed_seq = 0
        self.committed: Dict[int, Any] = {}

        # 2PC coordinator and participant state
        self.pending_2pc: Dict[str, Dict[str, Any]] = {}
        self.participant_2pc: Dict[str, Dict[str, Any]] = {}

        # WAL for undo
        self.wal: Dict[str, List[WALEntry]] = {}

        # retry queue
        self.retry_queue: List[PendingRetry] = []
        self.retry_lock = threading.Lock()

        # new-view tracking
        self.new_view_history: List[Dict[str, Any]] = []

        # exactly-once replies
        self.last_reply: Dict[str, Tuple[float, Dict[str, Any]]] = {}

        # leader tracking
        self.epoch = 0
        self.leader_id: Optional[int] = None
        self.cluster_nodes = get_nodes_for_cluster(self.cluster_id)
        self.quorum_size = len(self.cluster_nodes) // 2 + 1

        # timers
        timeout_offset = (node_id - get_nodes_for_cluster(self.cluster_id)[0]) * 300
        self.leader_timeout_ms = CONFIG["base_leader_timeout_ms"] + timeout_offset
        self.timer_start: Optional[float] = None
        self.pending_seq: Optional[int] = None

        self._lock = threading.RLock()

        LOG.info(f"n{node_id}: initialized in cluster {self.cluster_id}, quorum={self.quorum_size}")

    # start node threads
    def start(self):
        self.running = True
        self.thread.start()

        retry_thread = threading.Thread(target=self._retry_processor, daemon=True)
        retry_thread.start()

        timer_thread = threading.Thread(target=self._timer_monitor, daemon=True)
        timer_thread.start()

        LOG.info(f"n{self.node_id}: started")

    # stop node
    def stop(self):
        self.running = False
        LOG.info(f"n{self.node_id}: stopped")

    # simulate failure
    def fail(self):
        with self._lock:
            self.active = False
            self.is_leader = False
            self.timer_start = None
            self.pending_seq = None
        LOG.info(f"n{self.node_id}: FAILED")

    # recover node
    def recover(self):
        with self._lock:
            self.active = True
            self.timer_start = None
            self.pending_seq = None
        LOG.info(f"n{self.node_id}: RECOVERED")

        if self.leader_id and self.leader_id != self.node_id:
            self.net.send(self.leader_id, {
                "type": MsgType.CATCHUP_REQUEST.value,
                "from": self.node_id,
                "last_seq": self.last_executed_seq
            })

    # set leader flag and ballot
    def set_leader(self, is_leader: bool, ballot: Optional[Tuple[int, int]] = None):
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

    # get balance with default
    def get_balance(self, key: int) -> int:
        return self.state.get(key, CONFIG["default_balance"])

    # set balance
    def set_balance(self, key: int, balance: int):
        self.state[key] = balance

    # monitor leader timeouts
    def _timer_monitor(self):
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

    # process retry queue
    def _retry_processor(self):
        while self.running:
            time.sleep(CONFIG["retry_interval_s"])
            if not self.active or not self.is_leader:
                continue

            with self.retry_lock:
                if not self.retry_queue:
                    continue

                still_pending = []
                for pending in self.retry_queue:
                    txn = pending.txn
                    keys_needed = self._get_keys_for_txn(txn)

                    can_process = True
                    for key in keys_needed:
                        if key in self.locks:
                            can_process = False
                            break

                    if can_process:
                        LOG.info(f"n{self.node_id}: retrying previously locked txn {txn}")
                        self._process_write_request(pending.client_id, pending.timestamp, txn)
                    else:
                        if time.time() - pending.added_at < 30:
                            still_pending.append(pending)
                        else:
                            LOG.info(f"n{self.node_id}: dropping stale retry txn {txn}")

                self.retry_queue = still_pending

    # extract keys from txn
    def _get_keys_for_txn(self, txn: Dict[str, Any]) -> List[int]:
        keys = []
        if "from" in txn:
            keys.append(int(txn["from"]))
        if "to" in txn:
            keys.append(int(txn["to"]))
        return keys

    # main message loop
    def _run(self):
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

    # dispatch messages
    def _handle_message(self, msg: Dict[str, Any]):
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

    # handle client requests
    def _on_request(self, msg: Dict[str, Any]):
        client_id = msg.get("client_id")
        timestamp = msg.get("timestamp")
        txn = msg.get("txn", {})

        LOG.info(f"n{self.node_id}: received REQUEST from {client_id} txn={txn}")

        last = self.last_reply.get(client_id)
        if last and timestamp <= last[0]:
            LOG.info(f"n{self.node_id}: duplicate request, resending reply")
            self.net.send_client(client_id, last[1])
            return

        # read-only: no consensus
        if txn.get("type") == "READ":
            key = int(txn.get("key"))
            key_cluster = get_cluster_for_key(key)
            if key_cluster != self.cluster_id:
                LOG.info(f"n{self.node_id}: READ for key {key} not in our cluster {self.cluster_id}")
                reply = {
                    "type": MsgType.REPLY.value,
                    "client_id": client_id,
                    "timestamp": timestamp,
                    "result": "error",
                    "error": f"Key {key} not in cluster {self.cluster_id}"
                }
                self.net.send_client(client_id, reply)
                return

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

        # write: needs consensus
        if not self.is_leader:
            if self.leader_id and self.leader_id != self.node_id:
                LOG.info(f"n{self.node_id}: forwarding to leader n{self.leader_id}")
                self.net.send(self.leader_id, msg)
            return

        self._process_write_request(client_id, timestamp, txn)

    # process write as leader
    def _process_write_request(self, client_id: str, timestamp: float, txn: Dict[str, Any]):
        src = int(txn.get("from"))
        dst = int(txn.get("to"))
        amt = int(txn.get("amt"))

        src_cluster = get_cluster_for_key(src)
        dst_cluster = get_cluster_for_key(dst)

        txn_id = f"{client_id}:{timestamp}"

        if src_cluster == dst_cluster == self.cluster_id:
            self._process_intra_shard(client_id, timestamp, txn, txn_id)
        elif src_cluster == self.cluster_id:
            self._process_cross_shard_coordinator(client_id, timestamp, txn, txn_id, dst_cluster)
        else:
            LOG.warning(f"n{self.node_id}: received cross-shard request where we're not coordinator")

    # intra-shard processing with locks
    def _process_intra_shard(self, client_id: str, timestamp: float, txn: Dict[str, Any], txn_id: str):
        src = int(txn.get("from"))
        dst = int(txn.get("to"))

        if src in self.locks or dst in self.locks:
            LOG.info(f"n{self.node_id}: keys locked (src={src} locked={src in self.locks}, dst={dst} locked={dst in self.locks}), adding to retry queue")
            with self.retry_lock:
                self.retry_queue.append(PendingRetry(txn=txn, client_id=client_id, timestamp=timestamp))
            return

        # lock keys
        self.locks[src] = txn_id
        self.locks[dst] = txn_id

        # propose via Paxos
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

        self.log[seq] = LogEntry(seq=seq, ballot=self.leader_ballot, phase=Phase.INTRA, txn=txn, status=TxnStatus.PENDING, txn_id=txn_id)

        accept_msg = {
            "type": MsgType.ACCEPT.value,
            "from": self.node_id,
            "ballot": self.leader_ballot,
            "seq": seq,
            "phase": Phase.INTRA.value,
            "value": value
        }

        LOG.info(f"n{self.node_id}: LEADER proposing INTRA seq={seq} txn={txn}")
        for node_id in self.cluster_nodes:
            self.net.send(node_id, accept_msg)

    # cross-shard coordinator: start 2PC
    def _process_cross_shard_coordinator(self, client_id: str, timestamp: float, txn: Dict[str, Any], txn_id: str, participant_cluster: int):
        src = int(txn.get("from"))
        amt = int(txn.get("amt"))

        if src in self.locks:
            LOG.info(f"n{self.node_id}: sender {src} locked, adding cross-shard to retry queue")
            with self.retry_lock:
                self.retry_queue.append(PendingRetry(txn=txn, client_id=client_id, timestamp=timestamp))
            return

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

        # lock sender
        self.locks[src] = txn_id

        # track 2PC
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

        # send PREPARE_2PC to participant leader
        participant_leader = get_nodes_for_cluster(participant_cluster)[0]
        prepare_2pc_msg = {"type": MsgType.PREPARE_2PC.value, "from": self.node_id, "txn_id": txn_id, "txn": txn}
        LOG.info(f"n{self.node_id}: sending PREPARE_2PC to n{participant_leader} for txn_id={txn_id}")
        self.net.send(participant_leader, prepare_2pc_msg)

        # start Paxos PREPARE in this cluster
        seq = self.next_seq
        self.next_seq += 1
        self.pending_2pc[txn_id]["prepare_seq"] = seq

        value = {"txn": txn, "client_id": client_id, "timestamp": timestamp, "txn_id": txn_id, "phase": Phase.PREPARE.value}

        self.proposed_values[seq] = value
        self.accepted_acks[seq] = set()

        self.log[seq] = LogEntry(seq=seq, ballot=self.leader_ballot, phase=Phase.PREPARE, txn=txn, status=TxnStatus.PENDING, txn_id=txn_id)

        accept_msg = {
            "type": MsgType.ACCEPT.value,
            "from": self.node_id,
            "ballot": self.leader_ballot,
            "seq": seq,
            "phase": Phase.PREPARE.value,
            "value": value
        }

        LOG.info(f"n{self.node_id}: COORDINATOR proposing PREPARE phase seq={seq} txn_id={txn_id}")
        for node_id in self.cluster_nodes:
            self.net.send(node_id, accept_msg)

    # participant receives PREPARE_2PC
    def _on_prepare_2pc(self, msg: Dict[str, Any]):
        if not self.is_leader:
            if self.leader_id:
                self.net.send(self.leader_id, msg)
            return

        coordinator_node = msg.get("from")
        txn_id = msg.get("txn_id")
        txn = msg.get("txn")
        dst = int(txn.get("to"))

        LOG.info(f"n{self.node_id}: received PREPARE_2PC from n{coordinator_node} txn_id={txn_id}")

        if dst in self.locks:
            LOG.info(f"n{self.node_id}: receiver {dst} locked, aborting 2PC")
            self.net.send(coordinator_node, {"type": MsgType.ABORT_2PC.value, "from": self.node_id, "txn_id": txn_id})
            self._replicate_2pc_decision(txn_id, txn, Phase.ABORT, coordinator_node)
            return

        # lock receiver
        self.locks[dst] = txn_id

        self.participant_2pc[txn_id] = {"coordinator_node": coordinator_node, "txn": txn, "status": "preparing", "prepare_seq": None}

        seq = self.next_seq
        self.next_seq += 1
        self.participant_2pc[txn_id]["prepare_seq"] = seq

        value = {"txn": txn, "txn_id": txn_id, "phase": Phase.PREPARE.value, "coordinator_node": coordinator_node}

        self.proposed_values[seq] = value
        self.accepted_acks[seq] = set()

        self.log[seq] = LogEntry(seq=seq, ballot=self.leader_ballot, phase=Phase.PREPARE, txn=txn, status=TxnStatus.PENDING, txn_id=txn_id)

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

    # replicate ABORT/COMMIT decision via Paxos
    def _replicate_2pc_decision(self, txn_id: str, txn: Dict[str, Any], phase: Phase, coordinator_node: int):
        seq = self.next_seq
        self.next_seq += 1

        value = {"txn": txn, "txn_id": txn_id, "phase": phase.value, "coordinator_node": coordinator_node}

        self.proposed_values[seq] = value
        self.accepted_acks[seq] = set()

        self.log[seq] = LogEntry(seq=seq, ballot=self.leader_ballot, phase=phase, txn=txn, status=TxnStatus.PENDING, txn_id=txn_id)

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

    # handle ACCEPT message
    def _on_accept(self, msg: Dict[str, Any]):
        ballot = tuple(msg.get("ballot"))
        seq = msg.get("seq")
        phase_str = msg.get("phase", Phase.INTRA.value)
        value = msg.get("value")
        sender = msg.get("from")

        phase = Phase(phase_str)

        LOG.info(f"n{self.node_id}: received ACCEPT seq={seq} phase={phase.name} from n{sender}")

        if self.highest_promised and ballot < self.highest_promised:
            LOG.info(f"n{self.node_id}: rejected ACCEPT (ballot too low)")
            return

        with self._lock:
            self.highest_promised = ballot
            self.accepted[seq] = (ballot, phase, value)
            self.leader_id = sender

            self.timer_start = time.time()
            self.pending_seq = seq

            txn = value.get("txn", {}) if isinstance(value, dict) else value
            txn_id = value.get("txn_id", "") if isinstance(value, dict) else ""

            self.log[seq] = LogEntry(seq=seq, ballot=ballot, phase=phase, txn=txn, status=TxnStatus.ACCEPTED, txn_id=txn_id)

        ack_msg = {
            "type": MsgType.ACCEPTED.value,
            "from": self.node_id,
            "to": sender,
            "seq": seq,
            "ballot": ballot,
            "phase": phase_str
        }
        self.net.send(sender, ack_msg)

    # handle ACCEPTED at leader
    def _on_accepted(self, msg: Dict[str, Any]):
        to = msg.get("to")
        if to != self.node_id or not self.is_leader:
            return

        seq = msg.get("seq")
        from_id = msg.get("from")
        phase_str = msg.get("phase", Phase.INTRA.value)

        self.accepted_acks.setdefault(seq, set()).add(from_id)
        ack_count = len(self.accepted_acks[seq]) + 1

        LOG.info(f"n{self.node_id}: received ACCEPTED seq={seq} phase={phase_str} from n{from_id} ({ack_count}/{self.quorum_size})")

        if ack_count >= self.quorum_size and seq not in self.committed:
            value = self.proposed_values.get(seq)
            self.committed[seq] = value

            if seq in self.log:
                self.log[seq].status = TxnStatus.COMMITTED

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

            self._handle_post_commit(seq, value, Phase(phase_str))

    # handle COMMIT message
    def _on_commit(self, msg: Dict[str, Any]):
        seq = msg.get("seq")
        value = msg.get("value")
        phase_str = msg.get("phase", Phase.INTRA.value)

        LOG.info(f"n{self.node_id}: received COMMIT seq={seq} phase={phase_str}")

        with self._lock:
            if self.pending_seq == seq:
                self.timer_start = None
                self.pending_seq = None

        self.committed[seq] = value

        if seq in self.log:
            self.log[seq].status = TxnStatus.COMMITTED

        self._try_apply()

    # actions after commit depending on phase
    def _handle_post_commit(self, seq: int, value: Dict[str, Any], phase: Phase):
        txn_id = value.get("txn_id", "")
        txn = value.get("txn", {})

        if phase == Phase.INTRA:
            return

        elif phase == Phase.PREPARE:
            if txn_id in self.pending_2pc:
                LOG.info(f"n{self.node_id}: COORDINATOR prepare committed seq={seq}, waiting for PREPARED")
            elif txn_id in self.participant_2pc:
                state = self.participant_2pc[txn_id]
                coordinator = state["coordinator_node"]
                LOG.info(f"n{self.node_id}: PARTICIPANT prepare committed, sending PREPARED to n{coordinator}")
                self.net.send(coordinator, {"type": MsgType.PREPARED.value, "from": self.node_id, "txn_id": txn_id})

        elif phase == Phase.COMMIT:
            LOG.info(f"n{self.node_id}: COMMIT phase completed for txn_id={txn_id}")

        elif phase == Phase.ABORT:
            LOG.info(f"n{self.node_id}: ABORT phase completed for txn_id={txn_id}")

    # handle PREPARED at coordinator
    def _on_prepared(self, msg: Dict[str, Any]):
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

        prepare_seq = state["prepare_seq"]
        if prepare_seq in self.committed:
            self._start_2pc_commit_phase(txn_id)

    # start commit phase for 2PC
    def _start_2pc_commit_phase(self, txn_id: str):
        state = self.pending_2pc[txn_id]
        txn = state["txn"]
        client_id = state["client_id"]
        timestamp = state["timestamp"]
        participant_cluster = state["participant_cluster"]
        prepare_seq = state["prepare_seq"]

        # use new seq linked by txn_id
        seq = self.next_seq
        self.next_seq += 1
        state["commit_seq"] = seq

        value = {"txn": txn, "client_id": client_id, "timestamp": timestamp, "txn_id": txn_id, "phase": Phase.COMMIT.value, "prepare_seq": prepare_seq}

        self.proposed_values[seq] = value
        self.accepted_acks[seq] = set()

        self.log[seq] = LogEntry(seq=seq, ballot=self.leader_ballot, phase=Phase.COMMIT, txn=txn, status=TxnStatus.PENDING, txn_id=txn_id)

        accept_msg = {
            "type": MsgType.ACCEPT.value,
            "from": self.node_id,
            "ballot": self.leader_ballot,
            "seq": seq,
            "phase": Phase.COMMIT.value,
            "value": value
        }

        LOG.info(f"n{self.node_id}: COORDINATOR starting COMMIT phase seq={seq} txn_id={txn_id}")
        for node_id in self.cluster_nodes:
            self.net.send(node_id, accept_msg)

    # handle ABORT_2PC from participant
    def _on_abort_2pc(self, msg: Dict[str, Any]):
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

        seq = self.next_seq
        self.next_seq += 1

        value = {"txn": txn, "client_id": client_id, "timestamp": timestamp, "txn_id": txn_id, "phase": Phase.ABORT.value}

        self.proposed_values[seq] = value
        self.accepted_acks[seq] = set()

        self.log[seq] = LogEntry(seq=seq, ballot=self.leader_ballot, phase=Phase.ABORT, txn=txn, status=TxnStatus.PENDING, txn_id=txn_id)

        accept_msg = {
            "type": MsgType.ACCEPT.value,
            "from": self.node_id,
            "ballot": self.leader_ballot,
            "seq": seq,
            "phase": Phase.ABORT.value,
            "value": value
        }

        LOG.info(f"n{self.node_id}: COORDINATOR starting ABORT phase seq={seq} txn_id={txn_id}")
        for node_id in self.cluster_nodes:
            self.net.send(node_id, accept_msg)

        reply = {"type": MsgType.REPLY.value, "client_id": client_id, "timestamp": timestamp, "result": "failed", "reason": "aborted"}
        self.net.send_client(client_id, reply)

    # handle COMMIT_2PC on participant
    def _on_commit_2pc(self, msg: Dict[str, Any]):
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

        state = self.participant_2pc[txn_id]
        txn = state["txn"]

        self._replicate_2pc_decision(txn_id, txn, Phase.COMMIT, coordinator)

        self.net.send(coordinator, {"type": MsgType.ACK_2PC.value, "from": self.node_id, "txn_id": txn_id})

    # handle ACK_2PC at coordinator
    def _on_ack_2pc(self, msg: Dict[str, Any]):
        txn_id = msg.get("txn_id")

        if txn_id in self.pending_2pc:
            state = self.pending_2pc[txn_id]
            client_id = state["client_id"]
            timestamp = state["timestamp"]

            LOG.info(f"n{self.node_id}: received ACK_2PC for txn_id={txn_id}")

            reply = {"type": MsgType.REPLY.value, "client_id": client_id, "timestamp": timestamp, "result": "success", "ballot": self.leader_ballot}
            self.last_reply[client_id] = (timestamp, reply)
            self.net.send_client(client_id, reply)

    # apply committed entries in order
    def _try_apply(self):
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

    # execute a committed transaction
    def _execute(self, seq: int, value: Dict[str, Any]):
        if not isinstance(value, dict):
            return

        txn = value.get("txn", {})
        txn_id = value.get("txn_id", "")
        phase_str = value.get("phase", Phase.INTRA.value)
        phase = Phase(phase_str)
        client_id = value.get("client_id")
        timestamp = value.get("timestamp")

        if seq in self.log:
            self.log[seq].status = TxnStatus.EXECUTED

        if phase == Phase.INTRA:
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

            self.locks.pop(src, None)
            self.locks.pop(dst, None)

            if self.is_leader and client_id:
                reply = {"type": MsgType.REPLY.value, "client_id": client_id, "timestamp": timestamp, "result": result, "ballot": self.leader_ballot}
                self.last_reply[client_id] = (timestamp, reply)
                self.net.send_client(client_id, reply)

        elif phase == Phase.PREPARE:
            src = int(txn.get("from"))
            dst = int(txn.get("to"))
            amt = int(txn.get("amt"))

            src_cluster = get_cluster_for_key(src)
            dst_cluster = get_cluster_for_key(dst)

            if src_cluster == self.cluster_id:
                src_balance = self.get_balance(src)
                new_balance = src_balance - amt

                if txn_id not in self.wal:
                    self.wal[txn_id] = []
                self.wal[txn_id].append(WALEntry(txn_id=txn_id, key=src, old_balance=src_balance, new_balance=new_balance))

                self.set_balance(src, new_balance)
                LOG.info(f"n{self.node_id}: PREPARE executed (coordinator), {src}: {src_balance} -> {new_balance}")

            elif dst_cluster == self.cluster_id:
                LOG.info(f"n{self.node_id}: PREPARE executed (participant), waiting for COMMIT to credit {dst}")

        elif phase == Phase.COMMIT:
            src = int(txn.get("from"))
            dst = int(txn.get("to"))
            amt = int(txn.get("amt"))

            src_cluster = get_cluster_for_key(src)
            dst_cluster = get_cluster_for_key(dst)

            if dst_cluster == self.cluster_id and src_cluster != self.cluster_id:
                dst_balance = self.get_balance(dst)
                new_balance = dst_balance + amt
                self.set_balance(dst, new_balance)

                LOG.info(f"n{self.node_id}: COMMIT executed (participant), {dst}: {dst_balance} -> {new_balance}")

                self.locks.pop(dst, None)

                self.wal.pop(txn_id, None)
                self.participant_2pc.pop(txn_id, None)

            elif txn_id in self.pending_2pc:
                src = int(txn.get("from"))
                self.locks.pop(src, None)

                self.wal.pop(txn_id, None)

                state = self.pending_2pc[txn_id]
                participant_cluster = state["participant_cluster"]
                participant_leader = get_nodes_for_cluster(participant_cluster)[0]

                if self.is_leader:
                    self.net.send(participant_leader, {"type": MsgType.COMMIT_2PC.value, "from": self.node_id, "txn_id": txn_id})

        elif phase == Phase.ABORT:
            if txn_id in self.wal:
                for entry in reversed(self.wal[txn_id]):
                    LOG.info(f"n{self.node_id}: UNDO key={entry.key} balance={entry.old_balance}")
                    self.set_balance(entry.key, entry.old_balance)
                self.wal.pop(txn_id, None)

            if txn_id in self.pending_2pc:
                src = int(txn.get("from"))
                self.locks.pop(src, None)
                self.pending_2pc.pop(txn_id, None)
            elif txn_id in self.participant_2pc:
                dst = int(txn.get("to"))
                self.locks.pop(dst, None)
                self.participant_2pc.pop(txn_id, None)

    # start leader election
    def _start_election(self):
        with self._lock:
            self.epoch += 1
            ballot = (self.epoch, self.node_id)
            self.promise_collection = {"ballot": ballot, "promises": []}

        LOG.info(f"n{self.node_id}: starting election with ballot={ballot}")

        prepare_msg = {"type": MsgType.PREPARE.value, "from": self.node_id, "ballot": ballot}
        for node_id in self.cluster_nodes:
            self.net.send(node_id, prepare_msg)

    # handle PREPARE message
    def _on_prepare(self, msg: Dict[str, Any]):
        ballot = tuple(msg.get("ballot"))
        proposer = msg.get("from")

        if self.highest_promised and ballot <= self.highest_promised:
            return

        with self._lock:
            self.highest_promised = ballot

            acceptlog = []
            for seq, (ab, phase, val) in self.accepted.items():
                acceptlog.append((ab, seq, phase.value, val))

        promise_msg = {"type": MsgType.PROMISE.value, "from": self.node_id, "to": proposer, "ballot": ballot, "acceptlog": acceptlog}
        self.net.send(proposer, promise_msg)

    # handle PROMISE message
    def _on_promise(self, msg: Dict[str, Any]):
        ballot = tuple(msg.get("ballot"))

        if not hasattr(self, "promise_collection") or self.promise_collection.get("ballot") != ballot:
            return

        self.promise_collection["promises"].append(msg)

        if len(self.promise_collection["promises"]) >= self.quorum_size:
            self._become_leader(ballot)

    # become leader and send NEW-VIEW
    def _become_leader(self, ballot: Tuple[int, int]):
        LOG.info(f"n{self.node_id}: becoming leader with ballot={ballot}")

        all_accepted = {}
        for promise in self.promise_collection["promises"]:
            for (ab, seq, phase_str, val) in promise.get("acceptlog", []):
                ab = tuple(ab)
                if seq not in all_accepted or ab > all_accepted[seq][0]:
                    all_accepted[seq] = (ab, phase_str, val)

        max_seq = max(all_accepted.keys()) if all_accepted else 0
        max_seq = max(max_seq, self.last_executed_seq)
        self.next_seq = max_seq + 1

        self.is_leader = True
        self.leader_ballot = ballot
        self.leader_id = self.node_id

        acceptlog = []
        for seq in range(1, self.next_seq):
            if seq in all_accepted:
                ab, phase_str, val = all_accepted[seq]
                acceptlog.append((ballot, seq, phase_str, val))
            elif seq not in self.committed:
                noop_val = {"txn": ("NO-OP",), "phase": Phase.INTRA.value}
                acceptlog.append((ballot, seq, Phase.INTRA.value, noop_val))

        self.new_view_history.append({"ballot": ballot, "acceptlog": acceptlog, "timestamp": time.time()})

        newview_msg = {"type": MsgType.NEWVIEW.value, "from": self.node_id, "ballot": ballot, "acceptlog": acceptlog}
        for node_id in self.cluster_nodes:
            self.net.send(node_id, newview_msg)

    # handle NEW-VIEW
    def _on_newview(self, msg: Dict[str, Any]):
        ballot = tuple(msg.get("ballot"))
        proposer = msg.get("from")
        acceptlog = msg.get("acceptlog", [])

        LOG.info(f"n{self.node_id}: received NEWVIEW from n{proposer} ballot={ballot}")

        with self._lock:
            self.leader_id = proposer
            self.timer_start = None

        for (ab, seq, phase_str, val) in acceptlog:
            ab = tuple(ab)
            if not self.highest_promised or ab >= self.highest_promised:
                with self._lock:
                    self.highest_promised = ab
                    self.accepted[seq] = (ab, Phase(phase_str), val)

                self.net.send(proposer, {"type": MsgType.ACCEPTED.value, "from": self.node_id, "to": proposer, "seq": seq, "ballot": ab, "phase": phase_str})

    # catch-up request handler
    def _on_catchup_request(self, msg: Dict[str, Any]):
        if not self.is_leader:
            return

        requester = msg.get("from")
        last_seq = msg.get("last_seq")

        commits = []
        for seq in range(last_seq + 1, self.last_executed_seq + 1):
            if seq in self.committed:
                commits.append((seq, self.committed[seq]))

        if commits:
            self.net.send(requester, {"type": MsgType.CATCHUP_RESPONSE.value, "from": self.node_id, "commits": commits})

    # catch-up response handler
    def _on_catchup_response(self, msg: Dict[str, Any]):
        commits = msg.get("commits", [])
        for (seq, value) in commits:
            if seq not in self.committed:
                self.committed[seq] = value
        self._try_apply()


# Manager for the whole cluster system
class ClusterManager:
    def __init__(self):
        self.net = ClusterNetwork()
        self.nodes: Dict[int, ClusterNode] = {}
        self.clients: Dict[str, Any] = {}
        self.txn_start_times: Dict[str, float] = {}
        self.txn_latencies: List[float] = []
        self.txn_count = 0

    # create 9 nodes and set initial leaders
    def initialize(self):
        LOG.info("Initializing 3 clusters with 3 nodes each...")
        for node_id in range(1, 10):
            node = ClusterNode(node_id, self.net)
            self.nodes[node_id] = node

        for cluster_id in [1, 2, 3]:
            leader_id = get_nodes_for_cluster(cluster_id)[0]
            ballot = (1, leader_id)
            self.nodes[leader_id].set_leader(True, ballot)

        for node in self.nodes.values():
            node.start()

        LOG.info("All nodes started. Leaders: n1, n4, n7")

    # stop all nodes
    def shutdown(self):
        for node in self.nodes.values():
            node.stop()

    # fail a node
    def fail_node(self, node_id: int):
        if node_id in self.nodes:
            self.nodes[node_id].fail()

    # recover a node
    def recover_node(self, node_id: int):
        if node_id in self.nodes:
            self.nodes[node_id].recover()

    # print balance across cluster nodes
    def PrintBalance(self, key: int) -> str:
        cluster_id = get_cluster_for_key(key)
        nodes = get_nodes_for_cluster(cluster_id)

        results = []
        for nid in nodes:
            balance = self.nodes[nid].get_balance(key)
            results.append(f"n{nid}: {balance}")

        return f"PrintBalance({key}): " + ", ".join(results)

    # print modified balances on all nodes
    def PrintDB(self) -> str:
        lines = ["PrintDB - Modified Balances:"]

        for nid in sorted(self.nodes.keys()):
            node = self.nodes[nid]
            if node.state:
                modified = [f"{k}:{v}" for k, v in sorted(node.state.items())]
                lines.append(f"  n{nid}: {' '.join(modified)}")
            else:
                lines.append(f"  n{nid}: (no modifications)")

        return "\n".join(lines)

    # print logs
    def PrintLog(self, node_id: Optional[int] = None) -> str:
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

    # print status per slot
    def PrintStatus(self, slot: int) -> str:
        lines = [f"PrintStatus(slot={slot}):"]

        for nid in sorted(self.nodes.keys()):
            node = self.nodes[nid]
            if slot in node.log:
                status = node.log[slot].status.value
            else:
                status = "X"
            lines.append(f"  n{nid}: {status}")

        return "\n".join(lines)

    # print NEW-VIEW history
    def PrintView(self) -> str:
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

    # performance summary
    def Performance(self) -> str:
        if not self.txn_latencies:
            return "Performance: No transactions completed yet"

        avg_lat = sum(self.txn_latencies) / len(self.txn_latencies)
        sorted_lat = sorted(self.txn_latencies)
        p50 = sorted_lat[len(sorted_lat) // 2]
        p95 = sorted_lat[int(len(sorted_lat) * 0.95)]

        total_time = max(self.txn_latencies) if self.txn_latencies else 1
        throughput = len(self.txn_latencies) / (total_time / 1000) if total_time > 0 else 0

        return (f"Performance:\n"
                f"  Transactions: {len(self.txn_latencies)}\n"
                f"  Avg Latency: {avg_lat:.2f}ms\n"
                f"  Throughput: {throughput:.1f} txn/s")
