import threading
import queue
import time
import logging
import random
import uuid
from typing import Any, Callable, Dict, List, Optional, Set, Tuple

try:
    from .storage import DurableStorage
except ImportError:
    DurableStorage = None

logging.basicConfig(level=logging.CRITICAL)
LOG = logging.getLogger("paxos")
LOG.setLevel(logging.CRITICAL)

config = {
    "num_nodes": 9,
    "nodes_per_cluster": 3,
    "num_clients": 10,
    "base_leader_timeout_ms": 1000,  # 1 second normal timer
    "election_window_s": 1.5,  # 1.5 seconds prepare timer
    "client_timeout_ms": 500,
    "command_processing_delay_s": 0.1, 
    "default_balance": 10,
    }
config["quorum_size"] = config["nodes_per_cluster"] // 2 + 1  # 2 for 3-node clusters

# Message types
MT_REQUEST = "REQUEST"
MT_PREPARE = "PREPARE"
MT_PROMISE = "PROMISE"
MT_NEWVIEW = "NEWVIEW"
MT_ACCEPT = "ACCEPT"
MT_ACCEPTED = "ACCEPTED"
MT_COMMIT = "COMMIT"
MT_REPLY = "REPLY"
MT_CATCHUP_REQUEST = "CATCHUP_REQUEST"
MT_CATCHUP_RESPONSE = "CATCHUP_RESPONSE"

# 2PC Message types
MT_2PC_PREPARE = "2PC_PREPARE"
MT_2PC_PREPARED = "2PC_PREPARED"
MT_2PC_COMMIT = "2PC_COMMIT"
MT_2PC_ABORT = "2PC_ABORT"
MT_2PC_ACK = "2PC_ACK"

Message = Dict[str, Any]
Ballot = Tuple[int, int]
AcceptEntry = Tuple[Ballot, int, int, Optional[str], Any]  # (ballot, slot, seq, phase, value)


class PaxosNetwork:
    
    def __init__(self):
        self.queues: Dict[int, queue.Queue] = {}
        self.clients: Dict[str, Any] = {}
        self.lock = threading.Lock()

    def register(self, node_id: int) -> queue.Queue:
        with self.lock:
            q = queue.Queue()
            self.queues[node_id] = q
            return q
    
    def flush_queues(self):
        with self.lock:
            for q in self.queues.values():
                while not q.empty():
                    try:
                        q.get_nowait()
                    except queue.Empty:
                        break

    def register_client(self, client_id: str, client_obj: Any):
        with self.lock:
            self.clients[client_id] = client_obj

    def send(self, to: int, msg: Message):
        q = self.queues.get(to)
        if q:
            q.put(msg)

    def broadcast(self, msg: Message):
        with self.lock:
            for node_id, q in self.queues.items():
                q.put(msg.copy())

    def send_client(self, client_id: str, msg: Message):
        with self.lock:
            client = self.clients.get(client_id)
        if client:
            try:
                client.on_reply(msg)
            except Exception:
                LOG.exception(f"Error delivering reply to {client_id}")


class PaxosNode:
    
    def __init__(self, node_id: int, network: PaxosNetwork, cfg: Dict[str, Any],
                 storage: Optional["DurableStorage"] = None,
                 cluster_id: int = None, cluster_nodes: List[int] = None):
        self.node_id = node_id
        self.net = network
        self.config = cfg
        self.storage = storage
        
        # Cluster configuration
        self.cluster_id = cluster_id
        self.cluster_nodes = cluster_nodes if cluster_nodes else list(range(1, cfg["num_nodes"] + 1))

        self.inbox = self.net.register(node_id)
        self.thread = threading.Thread(target=self._run, daemon=True, name=f"node-{node_id}")
        self.running = False
        self.active = True

        # Acceptor state (keyed by slot)
        self.highest_promised: Optional[Ballot] = None
        self.accepted: Dict[int, Tuple[int, Optional[str], Ballot, Any]] = {}  # slot -> (seq, phase, ballot, value)

        # Learner state (keyed by slot)
        self.committed: Dict[int, Tuple[int, Optional[str], Any]] = {}  # slot -> (seq, phase, value)
        self.last_executed_slot = 0

        # Leader state
        self.is_leader = False
        self.leader_ballot: Optional[Ballot] = None
        self.next_seq = 1
        self.next_slot = 1
        self.accepted_acks: Dict[int, Set[int]] = {}  # slot -> set of node_ids
        self.proposed_values: Dict[int, Tuple[int, Optional[str], Any]] = {}  # slot -> (seq, phase, value)

        # Promise collection
        self.promise_collection: Dict[str, Any] = {}

        # Exactly-once
        self.last_reply: Dict[str, Tuple[float, Message]] = {}
        self.learner_callbacks: List[Callable[[int, int, Optional[str], Any], None]] = []
        self.state: Dict[int, int] = {}
        
        # Lock release callback
        self.lock_release_callback: Optional[Callable[[str], None]] = None

        # Leader tracking
        self.epoch = 0
        self.leader_id: Optional[int] = None

        # TIMER 1: Normal timer - tracks ALL pending slots
        timeout_variation = (node_id - 1) * 500
        self.normal_timeout_ms = self.config["base_leader_timeout_ms"] + timeout_variation
        self.normal_timer_start: Optional[float] = None
        self.pending_slots: Set[int] = set()  # Track ALL uncommitted slots

        # TIMER 2: Prepare timer
        self.election_window_start: Optional[float] = None
        self.highest_prepare_in_window: Optional[Message] = None
        
        # Request queue
        self.pending_requests: List[Message] = []
        
        # 2PC tracking - Coordinator state
        self.pending_2pc: Dict[str, Dict[str, Any]] = {}  # txn_id -> coordinator state
        
        # 2PC tracking - Participant state
        self.participant_2pc: Dict[str, Dict[str, Any]] = {}  # txn_id -> participant state
        
        # In-progress transactions (to prevent duplicate processing)
        self.processing_txns: Set[str] = set()  # txn_ids currently being processed
        
        # Locking for 2PC
        self.locks: Dict[int, str] = {}  # key -> txn_id
        
        # WAL for undo (in-memory, backed by storage)
        self.wal_entries: Dict[str, List[Dict]] = {}  # txn_id -> [{key, old_bal, new_bal}]
        
        # Retry queue for locked transactions
        self.retry_queue: List[Dict] = []
        
        # NEW-VIEW history for PrintView
        self.new_view_history: List[Dict[str, Any]] = []

        self._lock = threading.RLock()  # Use RLock for re-entrant locking

        # Recovery
        if self.storage:
            self._recover_from_storage()

    def _recover_from_storage(self):
        
        try:
            st, last_slot, last_seq = self.storage.get_state_and_last_slot()
            self.state.update(st)
            self.last_executed_slot = last_slot

            # Ensure next_slot is at least last_executed_slot+1
            self.next_slot = max(self.next_slot, self.last_executed_slot + 1)

            # Load accepted entries
            accepted_raw = self.storage.load_accepted()
            for slot, (seq, phase, ballot, value) in accepted_raw.items():
                self.accepted[slot] = (seq, phase, ballot, value)

            # Load committed entries
            committed_raw = self.storage.load_committed()
            for slot, (seq, phase, value) in committed_raw.items():
                self.committed[slot] = (seq, phase, value)

            # Ensure next_seq is at least the maximum seen seq + 1
            max_seq = 0
            for v in list(self.accepted.values()) + list(self.committed.values()):
                try:
                    s = int(v[0]) if v and v[0] is not None else 0
                    if s > max_seq:
                        max_seq = s
                except Exception:
                    pass
            self.next_seq = max(self.next_seq, max_seq + 1)

            LOG.info(f"n{self.node_id}: recovered state - last_slot={last_slot}, next_slot={self.next_slot}")
        except Exception:
            LOG.exception(f"n{self.node_id}: storage recovery failed")

        try:
            st, last_slot, last_seq = self.storage.get_state_and_last_slot()
            self.state.update(st)
            self.last_executed_slot = last_slot
            
            paxos_state = self.storage.load_paxos_state()
            self.highest_promised = paxos_state.get("highest_promised")
            self.epoch = paxos_state.get("epoch", 0)
            self.leader_id = paxos_state.get("leader_id")
            self.next_seq = paxos_state.get("next_seq", 1)
            self.next_slot = paxos_state.get("next_slot", 1)
            
            self.next_slot = max(self.next_slot, self.last_executed_slot + 1)
            
            accepted_raw = self.storage.load_accepted()
            for slot, (seq, phase, ballot, value) in accepted_raw.items():
                self.accepted[slot] = (seq, phase, ballot, value)
            
            committed_raw = self.storage.load_committed()
            for slot, (seq, phase, value) in committed_raw.items():
                self.committed[slot] = (seq, phase, value)
            
            LOG.info(f"n{self.node_id}: recovered state - last_slot={last_slot}, next_slot={self.next_slot}")
        except Exception:
            LOG.exception(f"n{self.node_id}: storage recovery failed")

    def start(self):
        self.running = True
        self.thread.start()
        LOG.info(f"n{self.node_id}: started (normal_timeout={self.normal_timeout_ms}ms)")
        timer_thread = threading.Thread(target=self._timer_monitor, daemon=True)
        timer_thread.start()

    def stop(self):
        self.running = False
        if self.storage:
            self.storage.close()
        LOG.info(f"n{self.node_id}: stopped")

    def fail(self):
        with self._lock:
            self.active = False
            self.is_leader = False
            self.normal_timer_start = None
            self.election_window_start = None
            self.pending_slots.clear()
            self.pending_requests.clear()
        LOG.info(f"n{self.node_id}: FAILED")

    def recover(self):
        with self._lock:
            self.active = True
            self.normal_timer_start = None
            self.election_window_start = None
            self.pending_slots.clear()
        
        LOG.info(f"n{self.node_id}: RECOVERED")
        
        if self.leader_id and self.leader_id != self.node_id:
            catchup_msg = {
                "type": MT_CATCHUP_REQUEST,
                "from": self.node_id,
                "last_slot": self.last_executed_slot
            }
            LOG.info(f"n{self.node_id}: requesting catch-up from n{self.leader_id}")
            self.net.send(self.leader_id, catchup_msg)

    def cluster_broadcast(self, msg: Message):
        for node_id in self.cluster_nodes:
            self.net.send(node_id, msg.copy())

    def register_learner(self, cb: Callable[[int, int, Optional[str], Any], None]):
        self.learner_callbacks.append(cb)

    def set_leader(self, leader_flag: bool, ballot: Optional[Ballot] = None):
        with self._lock:
            if not self.active and leader_flag:
                return
            self.is_leader = leader_flag
            if ballot:
                self.leader_ballot = ballot
                self.epoch = max(self.epoch, ballot[0])
            if leader_flag:
                self.leader_id = self.node_id
                self.normal_timer_start = None
                self.pending_slots.clear()
                queued = list(self.pending_requests)
                self.pending_requests.clear()
        
        LOG.info(f"n{self.node_id}: set_leader={leader_flag} ballot={ballot}")
        
        if leader_flag and queued:
            LOG.info(f"n{self.node_id}: processing {len(queued)} queued requests")
            for req in queued:
                self._on_request(req)

    def set_lock_release_callback(self, callback: Callable[[str], None]):
        self.lock_release_callback = callback
    
    def flush_state(self):
        # Use timeout to prevent deadlock during election
        acquired = self._lock.acquire(timeout=5.0)
        if not acquired:
            LOG.warning(f"n{self.node_id}: flush_state timeout waiting for lock, forcing")
            # Create a new lock to replace the potentially corrupted one
            self._lock = threading.RLock()
            acquired = self._lock.acquire(timeout=1.0)
        
        try:
            # Clear all locks
            self.locks.clear()
            
            # Clear WAL
            self.wal_entries.clear()
            
            # Clear 2PC state
            self.pending_2pc.clear()
            self.participant_2pc.clear()
            self.processing_txns.clear()
            
            # Clear retry queue
            self.retry_queue.clear()
            
            # Clear consensus state
            self.state.clear()
            self.committed.clear()
            self.accepted.clear()
            self.proposed_values.clear()
            self.accepted_acks.clear()
            self.promise_collection = {}  # Reset to empty dict
            self.pending_requests.clear()
            
            # Reset counters
            self.last_executed_slot = 0
            self.next_slot = 1
            self.next_seq = 1
            self.highest_promised = None
            self.epoch = 0  # Reset epoch
            
            # Clear timers
            self.normal_timer_start = None
            self.election_window_start = None
            self.pending_slots.clear()
            self.highest_prepare_in_window = None
            
            # Clear exactly-once
            self.last_reply.clear()
            
            # Clear NEW-VIEW history
            self.new_view_history.clear()
            
            # Reset leader state - CRITICAL: must be reset so set_leader works
            self.is_leader = False
            self.leader_id = None
            self.leader_ballot = None
        finally:
            try:
                self._lock.release()
            except:
                pass
        
        # Flush storage
        if self.storage:
            self.storage.flush_all()
        
        LOG.info(f"n{self.node_id}: state flushed")

    def _timer_monitor(self):
        last_retry_check = 0
        last_2pc_check = 0
        
        while self.running:
            time.sleep(0.05)
            now = time.time()
            
            # Process retry queue (leader only, every 0.5s)
            if self.active and self.is_leader and now - last_retry_check >= 0.5:
                last_retry_check = now
                self._process_retry_queue()
            
            # Check 2PC timeouts (leader only, every 1s)
            if self.active and self.is_leader and now - last_2pc_check >= 1.0:
                last_2pc_check = now
                self._check_2pc_timeouts()
            
            if not self.active or self.is_leader:
                continue
            
            # TIMER 2: Prepare Timer (higher priority)
            with self._lock:
                prepare_start = self.election_window_start
            
            if prepare_start:
                elapsed = (now - prepare_start) * 1000.0
                if elapsed >= self.config["election_window_s"] * 1000.0:
                    LOG.info(f"n{self.node_id}: prepare timer expired (4s)")
                    self._handle_prepare_timer_timeout()
                    continue
            
            # Normal Timer
            with self._lock:
                timer_start = self.normal_timer_start
                has_pending = len(self.pending_slots) > 0
            
            if timer_start and has_pending and not prepare_start:
                elapsed = (now - timer_start) * 1000.0
                if elapsed >= self.normal_timeout_ms:
                    LOG.info(f"n{self.node_id}: normal timer expired ({self.normal_timeout_ms}ms)")
                    with self._lock:
                        self.normal_timer_start = None
                        self.pending_slots.clear()
                    self._start_election()
    
    def _process_retry_queue(self):
        with self._lock:
            if not self.retry_queue:
                return
            
            still_pending = []
            for entry in self.retry_queue:
                msg = entry.get("msg", {})
                txn = msg.get("txn", {})
                txn_id = msg.get("txn_id") or f"{msg.get('client_id')}:{msg.get('timestamp')}"
                
                src = int(txn.get("from", 0))
                dst = int(txn.get("to", 0))
                
                keys_to_check = []
                if self._get_cluster_for_key(src) == self.cluster_id:
                    keys_to_check.append(src)
                if self._get_cluster_for_key(dst) == self.cluster_id:
                    keys_to_check.append(dst)
                
                # Check if all keys are unlocked
                can_process = True
                for key in keys_to_check:
                    if key in self.locks and self.locks[key] != txn_id:
                        can_process = False
                        break
                
                if can_process:
                    LOG.info(f"n{self.node_id}: retrying previously locked transaction")
                    # Re-queue as a fresh request
                    self.inbox.put(msg)
                elif time.time() - entry.get("added_at", 0) < 30:
                    still_pending.append(entry)
                else:
                    LOG.info(f"n{self.node_id}: dropping stale retry")
            
            self.retry_queue = still_pending
    
    def _check_2pc_timeouts(self):
        now = time.time()
        timeout_s = 5.0  # 5 second timeout for 2PC
        
        timed_out = []
        with self._lock:
            for txn_id, state in self.pending_2pc.items():
                if state.get("status") == "preparing":
                    # If we've received PREPARED from participant, we MUST commit
                    if state.get("prepared_received"):
                        continue 
                    
                    # Check if it's been too long without PREPARED
                    start_time = state.get("start_time", now)
                    if now - start_time > timeout_s:
                        timed_out.append(txn_id)
        
        for txn_id in timed_out:
            LOG.warning(f"n{self.node_id}: 2PC timeout for txn_id={txn_id}, aborting")
            self._handle_2pc_timeout(txn_id)
    
    def _handle_2pc_timeout(self, txn_id: str):
        if txn_id not in self.pending_2pc:
            return
        
        state = self.pending_2pc[txn_id]
        txn = state["txn"]
        client_id = state["client_id"]
        timestamp = state["timestamp"]
        src = int(txn.get("from"))
        seq = state["seq"]
        
        # Replicate ABORT via Paxos with phase='A'
        self._propose_2pc_phase(txn_id, txn, "A", seq, None, is_participant=False)
        
        # Undo via WAL
        self._undo_wal(txn_id)
        
        # Release locks
        self._release_locks([src], txn_id)
        
        # Reply to client
        reply = {
            "type": MT_REPLY,
            "client_id": client_id,
            "timestamp": timestamp,
            "result": "failed",
            "reason": "2pc_timeout"
        }
        self._send_reply(client_id, reply)
        self.last_reply[client_id] = (timestamp, reply)
        
        self.pending_2pc.pop(txn_id, None)
        self.processing_txns.discard(txn_id)

    def _handle_prepare_timer_timeout(self):
        with self._lock:
            self.election_window_start = None
            highest_prepare = self.highest_prepare_in_window
            self.highest_prepare_in_window = None
        
        if highest_prepare:
            ballot = highest_prepare.get("ballot")
            proposer = highest_prepare.get("from")
            
            if not self.highest_promised or ballot > self.highest_promised:
                LOG.info(f"n{self.node_id}: replying to highest PREPARE {ballot}")
                self._reply_promise(proposer, ballot)
        else:
            LOG.info(f"n{self.node_id}: no PREPARE received, starting own election")
            self._start_election()

    def _start_election(self):
        with self._lock:
            self.normal_timer_start = None
            self.pending_slots.clear()
            
            # New ballot must be higher than highest_promised
            min_epoch = self.epoch + 1
            if self.highest_promised:
                min_epoch = max(min_epoch, self.highest_promised[0] + 1)
            
            self.epoch = min_epoch
            ballot: Ballot = (self.epoch, self.node_id)
            
            self.promise_collection = {
                "ballot": ballot,
                "promises": [],
                "start_time": time.time()
            }
        
        LOG.info(f"n{self.node_id}: broadcasting PREPARE ballot={ballot}")
        
        prepare_msg = {
            "type": MT_PREPARE,
            "from": self.node_id,
            "ballot": ballot
        }
        self.cluster_broadcast(prepare_msg)

    def _reply_promise(self, proposer_id: int, ballot: Ballot):
        with self._lock:
            self.highest_promised = ballot
            acceptlog: List[AcceptEntry] = []
            for slot, (seq, phase, ab, val) in self.accepted.items():
                acceptlog.append((ab, slot, seq, phase, val))
        
        # Log PROMISE to WAL
        if self.storage:
            try:
                record = {"type": "PROMISE", "ballot": ballot, "to": proposer_id, 
                         "acceptlog_count": len(acceptlog), "ts": time.time()}
                self.storage.append_wal(record)
            except Exception:
                pass
        
        promise_msg = {
            "type": MT_PROMISE,
            "from": self.node_id,
            "to": proposer_id,
            "ballot": ballot,
            "acceptlog": acceptlog
        }
        self.net.send(proposer_id, promise_msg)
        LOG.info(f"n{self.node_id}: sent PROMISE to n{proposer_id} with {len(acceptlog)} entries")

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

    def _handle_message(self, msg: Message):
        if not self.active:
            return
        
        mtype = msg.get("type")
        
        if mtype and mtype.startswith("2PC_"):
            self._on_2pc_message(msg)
            return
        
        handlers = {
            MT_REQUEST: self._on_request,
            MT_PREPARE: self._on_prepare,
            MT_PROMISE: self._on_promise,
            MT_NEWVIEW: self._on_newview,
            MT_ACCEPT: self._on_accept,
            MT_ACCEPTED: self._on_accepted,
            MT_COMMIT: self._on_commit,
            MT_CATCHUP_REQUEST: self._on_catchup_request,
            MT_CATCHUP_RESPONSE: self._on_catchup_response,
        }
        
        handler = handlers.get(mtype)
        if handler:
            handler(msg)
    
    def _on_2pc_message(self, msg: Message):
        mtype = msg.get("type")
        
        handlers = {
            MT_2PC_PREPARE: self._on_2pc_prepare,
            MT_2PC_PREPARED: self._on_2pc_prepared,
            MT_2PC_COMMIT: self._on_2pc_commit,
            MT_2PC_ABORT: self._on_2pc_abort,
            MT_2PC_ACK: self._on_2pc_ack,
        }
        
        handler = handlers.get(mtype)
        if handler:
            handler(msg)
    
    def _get_cluster_for_key(self, key: int) -> int:
        if key <= 3000:
            return 1
        elif key <= 6000:
            return 2
        else:
            return 3
    
    def _get_leader_for_cluster(self, cluster_id: int) -> int:
        # Default leaders: n1, n4, n7
        return (cluster_id - 1) * 3 + 1
    
    def _try_acquire_locks(self, keys: List[int], txn_id: str) -> bool:
        for key in keys:
            if key in self.locks and self.locks[key] != txn_id:
                return False
        for key in keys:
            self.locks[key] = txn_id
        return True
    
    def _release_locks(self, keys: List[int], txn_id: str):
        for key in keys:
            if self.locks.get(key) == txn_id:
                del self.locks[key]
    
    def _log_wal(self, txn_id: str, key: int, old_balance: int, new_balance: int):
        if txn_id not in self.wal_entries:
            self.wal_entries[txn_id] = []
        self.wal_entries[txn_id].append({
            "key": key,
            "old_balance": old_balance,
            "new_balance": new_balance
        })
        # Persist to storage
        if self.storage:
            self.storage.log_2pc_prepare(txn_id, 0, key, old_balance, new_balance)
    
    def _undo_wal(self, txn_id: str):
        entries = self.wal_entries.get(txn_id, [])
        for entry in reversed(entries):
            key = entry["key"]
            old_balance = entry["old_balance"]
            self.state[key] = old_balance
            LOG.info(f"n{self.node_id}: UNDO key={key} restored to {old_balance}")
        self.wal_entries.pop(txn_id, None)
        if self.storage:
            self.storage.undo_2pc_transaction(txn_id)
    
    def _clear_wal(self, txn_id: str):
        self.wal_entries.pop(txn_id, None)
        if self.storage:
            self.storage.clear_2pc_wal(txn_id)
    
    def _on_2pc_prepare(self, msg: Message):
        if not self.is_leader:
            # Forward to leader if we know it
            if self.leader_id and self.leader_id != self.node_id:
                self.net.send(self.leader_id, msg)
            return
        
        coordinator_node = msg.get("from")
        txn_id = msg.get("txn_id")
        txn = msg.get("txn")
        dst = int(txn.get("to"))
        
        LOG.info(f"n{self.node_id}: received 2PC_PREPARE from n{coordinator_node} txn_id={txn_id}")
        
        # Check lock on receiver
        if not self._try_acquire_locks([dst], txn_id):
            LOG.info(f"n{self.node_id}: receiver {dst} locked, sending ABORT")
            # Send abort to coordinator
            self.net.send(coordinator_node, {
                "type": MT_2PC_ABORT,
                "from": self.node_id,
                "txn_id": txn_id
            })
            # Allocate seq for abort entry
            seq = self.next_seq
            self.next_seq += 1
            # Replicate abort decision via Paxos with phase='A'
            self._propose_2pc_phase(txn_id, txn, "A", seq, coordinator_node, is_participant=True)
            return
        
        # Record as participant
        seq = self.next_seq
        self.next_seq += 1
        
        self.participant_2pc[txn_id] = {
            "coordinator_node": coordinator_node,
            "txn": txn,
            "seq": seq,  # SAME seq for both P and C phases
            "status": "preparing"
        }
        
        # Replicate PREPARE via Paxos with phase='P'
        self._propose_2pc_phase(txn_id, txn, "P", seq, coordinator_node, is_participant=True)
    
    def _on_2pc_prepared(self, msg: Message):
        if not self.is_leader:
            return
        
        txn_id = msg.get("txn_id")
        from_node = msg.get("from")
        
        if txn_id not in self.pending_2pc:
            LOG.info(f"n{self.node_id}: received PREPARED for unknown txn_id={txn_id}")
            return
        
        state = self.pending_2pc[txn_id]
        state["prepared_received"] = True
        
        LOG.info(f"n{self.node_id}: received 2PC_PREPARED from n{from_node} for txn_id={txn_id}")
        
        # Check if we can proceed to commit phase
        if state.get("coordinator_prepared") and state.get("prepared_received"):
            self._start_2pc_commit_phase(txn_id)
    
    def _on_2pc_commit(self, msg: Message):
        if not self.is_leader:
            if self.leader_id and self.leader_id != self.node_id:
                self.net.send(self.leader_id, msg)
            return
        
        txn_id = msg.get("txn_id")
        coordinator_node = msg.get("from")
        
        if txn_id not in self.participant_2pc:
            LOG.info(f"n{self.node_id}: received 2PC_COMMIT for unknown txn_id={txn_id}")
            return
        
        LOG.info(f"n{self.node_id}: received 2PC_COMMIT for txn_id={txn_id}")
        
        state = self.participant_2pc[txn_id]
        state["status"] = "committing"
        
        # Replicate COMMIT via Paxos with phase='C' using SAME seq
        seq = state["seq"]  # Use SAME seq as prepare phase
        self._propose_2pc_phase(txn_id, state["txn"], "C", seq, coordinator_node, is_participant=True)
        
        # Send ACK to coordinator
        self.net.send(coordinator_node, {
            "type": MT_2PC_ACK,
            "from": self.node_id,
            "txn_id": txn_id
        })
    
    def _on_2pc_abort(self, msg: Message):
        if not self.is_leader:
            return
        
        txn_id = msg.get("txn_id")
        
        if txn_id not in self.pending_2pc:
            return
        
        LOG.info(f"n{self.node_id}: received 2PC_ABORT for txn_id={txn_id}")
        
        state = self.pending_2pc[txn_id]
        txn = state["txn"]
        client_id = state["client_id"]
        timestamp = state["timestamp"]
        src = int(txn.get("from"))
        seq = state["seq"]
        
        # Replicate ABORT via Paxos with phase='A' using SAME seq
        self._propose_2pc_phase(txn_id, txn, "A", seq, None, is_participant=False)
        
        # Undo via WAL
        self._undo_wal(txn_id)
        
        # Release locks
        self._release_locks([src], txn_id)
        
        # Reply to client
        reply = {
            "type": MT_REPLY,
            "client_id": client_id,
            "timestamp": timestamp,
            "result": "failed",
            "reason": "participant_aborted"
        }
        self._send_reply(client_id, reply)
        self.last_reply[client_id] = (timestamp, reply)
        
        self.pending_2pc.pop(txn_id, None)
        self.processing_txns.discard(txn_id)
    
    def _on_2pc_ack(self, msg: Message):
        txn_id = msg.get("txn_id")
        
        if txn_id not in self.pending_2pc:
            return
        
        LOG.info(f"n{self.node_id}: received 2PC_ACK for txn_id={txn_id}")
        
        state = self.pending_2pc[txn_id]
        client_id = state["client_id"]
        timestamp = state["timestamp"]
        txn = state["txn"]
        src = int(txn.get("from"))
        
        # Clear WAL
        self._clear_wal(txn_id)
        
        # Release locks
        self._release_locks([src], txn_id)
        
        # Reply to client
        reply = {
            "type": MT_REPLY,
            "client_id": client_id,
            "timestamp": timestamp,
            "result": "success",
            "ballot": self.leader_ballot
        }
        self._send_reply(client_id, reply)
        self.last_reply[client_id] = (timestamp, reply)
        
        self.pending_2pc.pop(txn_id, None)
        self.processing_txns.discard(txn_id)
    
    def _start_2pc_commit_phase(self, txn_id: str):
        if txn_id not in self.pending_2pc:
            return
        
        state = self.pending_2pc[txn_id]
        if state.get("commit_started"):
            return
        state["commit_started"] = True
        
        txn = state["txn"]
        seq = state["seq"]  # Use SAME seq as prepare phase
        participant_cluster = state["participant_cluster"]
        participant_leader = self._get_leader_for_cluster(participant_cluster)
        
        LOG.info(f"n{self.node_id}: starting COMMIT phase for txn_id={txn_id} (seq={seq})")
        
        # Replicate COMMIT via Paxos with phase='C' using SAME seq
        self._propose_2pc_phase(txn_id, txn, "C", seq, None, is_participant=False)
        
        # Send COMMIT to participant
        self.net.send(participant_leader, {
            "type": MT_2PC_COMMIT,
            "from": self.node_id,
            "txn_id": txn_id
        })
    
    def _propose_2pc_phase(self, txn_id: str, txn: Dict, phase: str, seq: int,
                           coordinator_node: Optional[int], is_participant: bool):
        slot = self.next_slot
        self.next_slot += 1
        
        value = {
            "txn": txn,
            "txn_id": txn_id,
            "phase": phase,
            "is_participant": is_participant,
            "coordinator_node": coordinator_node
        }
        
        self.proposed_values[slot] = (seq, phase, value)
        self.accepted_acks[slot] = {self.node_id}  # Self-vote
        
        # Accept locally
        self.accepted[slot] = (seq, phase, self.leader_ballot, value)
        
        # Broadcast ACCEPT with phase marker
        accept_msg = {
            "type": MT_ACCEPT,
            "from": self.node_id,
            "ballot": self.leader_ballot,
            "slot": slot,
            "seq": seq,
            "phase": phase,  # P, C, or A
            "value": value
        }
        
        LOG.info(f"n{self.node_id}: proposing 2PC phase={phase} slot={slot} seq={seq} txn_id={txn_id}")
        self.cluster_broadcast(accept_msg)

    def _on_request(self, msg: Message):
        client_id = msg.get("client_id")
        timestamp = msg.get("timestamp")
        txn = msg.get("txn", {})
        
        LOG.info(f"n{self.node_id}: received REQUEST from {client_id} txn={txn}")
        
        # Duplicate check
        last = self.last_reply.get(client_id)
        if last and timestamp <= last[0]:
            LOG.info(f"n{self.node_id}: duplicate request, resending reply")
            self._send_reply(client_id, last[1])
            return
        
        # READ - no consensus needed
        if txn.get("type") == "READ":
            key = txn.get("key")
            balance = self.state.get(key, self.config.get("default_balance", 10))
            reply = {
                "type": MT_REPLY,
                "client_id": client_id,
                "timestamp": timestamp,
                "read_value": balance,
                "result": "success"
            }
            LOG.info(f"n{self.node_id}: READ key={key} value={balance}")
            self._send_reply(client_id, reply)
            return
        
        # WRITE - must go through consensus
        if not self.is_leader:
            if self.leader_id and self.leader_id != self.node_id:
                LOG.info(f"n{self.node_id}: forwarding request to leader n{self.leader_id}")
                self.net.send(self.leader_id, msg)
                # Start timer - if leader doesn't respond, we'll elect new one
                with self._lock:
                    if not self.normal_timer_start:
                        self.normal_timer_start = time.time()
                        self.pending_slots.add(-1)  # Marker for pending request
                        LOG.info(f"n{self.node_id}: started timer waiting for leader response")
            else:
                LOG.info(f"n{self.node_id}: no leader known, queuing request and starting election timer")
                with self._lock:
                    self.pending_requests.append(msg)
                    # Start timer to trigger election if no leader emerges
                    if not self.normal_timer_start:
                        self.normal_timer_start = time.time()
                        self.pending_slots.add(-1)
            return
        src = int(txn.get("from", 0))
        dst = int(txn.get("to", 0))
        amt = int(txn.get("amt", 0))
        txn_id = msg.get("txn_id") or f"{client_id}:{timestamp}"
        
        src_cluster = self._get_cluster_for_key(src)
        dst_cluster = self._get_cluster_for_key(dst)
        if src_cluster != dst_cluster and src_cluster == self.cluster_id:
            self._process_cross_shard_as_coordinator(client_id, timestamp, txn, txn_id, dst_cluster)
            return
        # Check for duplicate
        if txn_id in self.processing_txns:
            LOG.info(f"n{self.node_id}: txn_id={txn_id} already in progress (intra), ignoring duplicate")
            return
        
        # Check locks
        keys_to_lock = []
        if self._get_cluster_for_key(src) == self.cluster_id:
            keys_to_lock.append(src)
        if self._get_cluster_for_key(dst) == self.cluster_id:
            keys_to_lock.append(dst)
        
        if not self._try_acquire_locks(keys_to_lock, txn_id):
            LOG.info(f"n{self.node_id}: keys locked, adding to retry queue")
            with self._lock:
                self.retry_queue.append({
                    "msg": msg,
                    "added_at": time.time()
                })
            return
        
        # Mark as processing
        self.processing_txns.add(txn_id)
        
        # Propose via Paxos
        phase = msg.get("phase")  # None for intra-shard
        
        slot = self.next_slot
        self.next_slot += 1
        
        seq = self.next_seq
        self.next_seq += 1
        
        value = {
            "txn": txn,
            "client_id": client_id,
            "timestamp": timestamp,
            "txn_id": txn_id,
            "keys_locked": keys_to_lock
        }
        
        self.proposed_values[slot] = (seq, phase, value)
        self.accepted_acks[slot] = {self.node_id}
        
        # Accept locally
        self.accepted[slot] = (seq, phase, self.leader_ballot, value)
        
        accept_msg = {
            "type": MT_ACCEPT,
            "from": self.node_id,
            "ballot": self.leader_ballot,
            "slot": slot,
            "seq": seq,
            "phase": phase,
            "value": value
        }
        
        LOG.info(f"n{self.node_id}: LEADER broadcasting ACCEPT slot={slot} seq={seq} phase={phase}")
        self.cluster_broadcast(accept_msg)
    
    def _process_cross_shard_as_coordinator(self, client_id: str, timestamp: float,
                                             txn: Dict, txn_id: str, participant_cluster: int):
        src = int(txn.get("from"))
        amt = int(txn.get("amt"))
        
        # Check if this txn_id is already being processed
        if txn_id in self.pending_2pc or txn_id in self.processing_txns:
            LOG.info(f"n{self.node_id}: txn_id={txn_id} already in progress, ignoring duplicate")
            return
        
        # Mark as processing
        self.processing_txns.add(txn_id)
        
        # Check 1: Lock on sender
        if not self._try_acquire_locks([src], txn_id):
            LOG.info(f"n{self.node_id}: sender {src} locked, adding to retry queue")
            self.processing_txns.discard(txn_id)
            with self._lock:
                self.retry_queue.append({
                    "msg": {"client_id": client_id, "timestamp": timestamp, "txn": txn, "txn_id": txn_id},
                    "added_at": time.time()
                })
            return
        
        # Check 2: Sufficient balance
        balance = self.state.get(src, self.config.get("default_balance", 10))
        if balance < amt:
            LOG.info(f"n{self.node_id}: insufficient balance {balance} < {amt}")
            self._release_locks([src], txn_id)
            reply = {
                "type": MT_REPLY,
                "client_id": client_id,
                "timestamp": timestamp,
                "result": "failed",
                "reason": "insufficient_balance"
            }
            self._send_reply(client_id, reply)
            return
        
        # Allocate seq for this transaction (SAME seq for P and C phases)
        seq = self.next_seq
        self.next_seq += 1
        
        # Record as coordinator
        self.pending_2pc[txn_id] = {
            "client_id": client_id,
            "timestamp": timestamp,
            "txn": txn,
            "participant_cluster": participant_cluster,
            "seq": seq,  # SAME seq for both P and C
            "status": "preparing",
            "coordinator_prepared": False,
            "prepared_received": False,
            "commit_started": False,
            "start_time": time.time()  # For timeout tracking
        }
        
        LOG.info(f"n{self.node_id}: starting 2PC as coordinator, txn_id={txn_id}, seq={seq}")
        
        # Send 2PC_PREPARE to participant cluster leader
        participant_leader = self._get_leader_for_cluster(participant_cluster)
        self.net.send(participant_leader, {
            "type": MT_2PC_PREPARE,
            "from": self.node_id,
            "txn_id": txn_id,
            "txn": txn
        })
        
        # Propose PREPARE phase via Paxos with phase='P'
        self._propose_2pc_phase(txn_id, txn, "P", seq, None, is_participant=False)

    def propose_2pc(self, seq: int, phase: str, txn: Dict[str, Any], 
                    client_id: str = None, timestamp: float = None, 
                    txn_id: str = None) -> Optional[int]:
        if not self.is_leader:
            return None
        
        slot = self.next_slot
        self.next_slot += 1
        
        if phase == 'P':
            self.next_seq = max(self.next_seq, seq + 1)
        
        if txn_id is None:
            txn_id = f"txn_{self.node_id}_{seq}_{int(time.time()*1000)}"
        
        value = {
            "txn": txn,
            "client_id": client_id,
            "timestamp": timestamp or time.time(),
            "txn_id": txn_id
        }
        
        self.proposed_values[slot] = (seq, phase, value)
        self.accepted_acks[slot] = {self.node_id}
        
        accept_msg = {
            "type": MT_ACCEPT,
            "from": self.node_id,
            "ballot": self.leader_ballot,
            "slot": slot,
            "seq": seq,
            "phase": phase,
            "value": value
        }
        
        LOG.info(f"n{self.node_id}: propose_2pc slot={slot} seq={seq} phase={phase}")
        self.cluster_broadcast(accept_msg)
        
        return slot

    def get_next_seq(self) -> int:
        seq = self.next_seq
        self.next_seq += 1
        return seq

    def _on_prepare(self, msg: Message):
        ballot = msg.get("ballot")
        sender = msg.get("from")
        
        LOG.info(f"n{self.node_id}: received PREPARE ballot={ballot} from n{sender}")
        
        # Log PREPARE to WAL
        if self.storage:
            try:
                record = {"type": "PREPARE", "ballot": ballot, "from": sender, "ts": time.time()}
                self.storage.append_wal(record)
            except Exception:
                pass
        
        if self.highest_promised and ballot <= self.highest_promised:
            LOG.info(f"n{self.node_id}: ignoring PREPARE (already promised {self.highest_promised})")
            return
        
        with self._lock:
            # Cancel normal timer
            if self.normal_timer_start:
                LOG.info(f"n{self.node_id}: canceling normal timer (received PREPARE)")
                self.normal_timer_start = None
                self.pending_slots.clear()  # was pending_seqs
            
            # Start/update prepare timer
            if not self.election_window_start:
                LOG.info(f"n{self.node_id}: starting prepare timer (4s)")
                self.election_window_start = time.time()
                self.highest_prepare_in_window = msg
            else:
                current_highest = self.highest_prepare_in_window.get("ballot", (0, 0)) if self.highest_prepare_in_window else (0, 0)
                if ballot > current_highest:
                    self.highest_prepare_in_window = msg

    def _on_promise(self, msg: Message):
        to = msg.get("to")
        if to != self.node_id:
            return
        
        ballot = msg.get("ballot")
        from_id = msg.get("from")
        acceptlog = msg.get("acceptlog", [])
        
        LOG.info(f"n{self.node_id}: received PROMISE from n{from_id} with {len(acceptlog)} entries")
        
        with self._lock:
            if not self.promise_collection or ballot != self.promise_collection.get("ballot"):
                return
            
            self.promise_collection["promises"].append(msg)
            promise_count = len(self.promise_collection["promises"]) + 1
            
            LOG.info(f"n{self.node_id}: collected {promise_count}/{self.config['quorum_size']} promises")
            
            if promise_count >= self.config["quorum_size"]:
                LOG.info(f"n{self.node_id}: quorum reached, creating NEW-VIEW")
                self._create_newview()

    def _create_newview(self):
        ballot = self.promise_collection["ballot"]
        promises = self.promise_collection["promises"]
        
        # Aggregate accepts by slot
        all_accepts: Dict[int, Tuple[Ballot, int, Optional[str], Any]] = {}
        
        for slot, (seq, phase, b, v) in self.accepted.items():
            all_accepts[slot] = (b, seq, phase, v)
        
        for promise in promises:
            acceptlog = promise.get("acceptlog", [])
            for entry in acceptlog:
                if len(entry) == 5:
                    b, slot, seq, phase, v = entry
                else:
                    b, seq, v = entry
                    slot = seq
                    phase = None
                
                if slot not in all_accepts or b > all_accepts[slot][0]:
                    all_accepts[slot] = (b, seq, phase, v)
        
        # Find range
        if all_accepts:
            min_slot = min(all_accepts.keys())
            max_slot = max(all_accepts.keys())
        else:
            min_slot = 1
            max_slot = 0
        
        start_slot = 1
        end_slot = max(max_slot, self.next_slot - 1)
        
        # Build ordered log with NO-OPs
        ordered_log: List[AcceptEntry] = []
        next_seq_for_noop = self.next_seq
        
        for slot in range(start_slot, end_slot + 1):
            if slot in all_accepts:
                _, seq, phase, val = all_accepts[slot]
                ordered_log.append((ballot, slot, seq, phase, val))
            else:
                ordered_log.append((ballot, slot, next_seq_for_noop, None, ("NO-OP",)))
                next_seq_for_noop += 1
        
        # Broadcast NEW-VIEW
        newview_msg = {
            "type": MT_NEWVIEW,
            "from": self.node_id,
            "ballot": ballot,
            "acceptlog": ordered_log
        }
        
        # Log NEW-VIEW to WAL
        if self.storage:
            try:
                record = {"type": "NEW-VIEW", "ballot": ballot, "entries": len(ordered_log), "ts": time.time()}
                self.storage.append_wal(record)
            except Exception:
                pass
        
        LOG.info(f"n{self.node_id}: broadcasting NEW-VIEW with {len(ordered_log)} entries")
        self.cluster_broadcast(newview_msg)
        
        # Store NEW-VIEW for PrintView
        self.new_view_history.append({
            "ballot": ballot,
            "proposer": self.node_id,
            "acceptlog": ordered_log,
            "timestamp": time.time()
        })
        
        # Become leader
        with self._lock:
            self.is_leader = True
            self.leader_ballot = ballot
            self.leader_id = self.node_id
            self.next_slot = end_slot + 1
            self.next_seq = next_seq_for_noop
            
            for (b, slot, seq, phase, val) in ordered_log:
                self.proposed_values[slot] = (seq, phase, val)
                self.accepted_acks[slot] = {self.node_id}
        
        self.promise_collection = {}
        
        LOG.info(f"n{self.node_id}: became leader with ballot={ballot}")

    def _on_newview(self, msg: Message):
        ballot = msg.get("ballot")
        proposer = msg.get("from")
        acceptlog: List[AcceptEntry] = msg.get("acceptlog", [])
        
        LOG.info(f"n{self.node_id}: received NEWVIEW from n{proposer} with {len(acceptlog)} entries")
        
        if self.storage:
            try:
                self.storage.save_newview(ballot, proposer, acceptlog)
            except Exception:
                LOG.exception(f"n{self.node_id}: failed to persist NEW-VIEW")
        
        with self._lock:
            if self.election_window_start:
                self.election_window_start = None
                self.highest_prepare_in_window = None
            
            self.leader_id = proposer
        
        for entry in acceptlog:
            if len(entry) == 5:
                ab, slot, seq, phase, val = entry
            else:
                ab, seq, val = entry
                slot = seq
                phase = None
            
            if not self.highest_promised or ballot >= self.highest_promised:
                with self._lock:
                    self.highest_promised = ballot
                    self.accepted[slot] = (seq, phase, ballot, val)
                
                if self.storage:
                    try:
                        self.storage.save_accepted(slot, seq, phase, ballot, val)
                    except Exception:
                        pass
                
                ack_msg = {
                    "type": MT_ACCEPTED,
                    "from": self.node_id,
                    "to": proposer,
                    "slot": slot,
                    "seq": seq,
                    "phase": phase,
                    "ballot": ballot
                }
                self.net.send(proposer, ack_msg)

    def _on_accept(self, msg: Message):
        ballot = msg.get("ballot")
        slot = msg.get("slot", msg.get("seq"))
        seq = msg.get("seq")
        phase = msg.get("phase")
        value = msg.get("value")
        sender = msg.get("from")
        
        txn = value.get("txn") if isinstance(value, dict) else value
        LOG.info(f"n{self.node_id}: received ACCEPT slot={slot} seq={seq} phase={phase} from n{sender}")
        
        if self.highest_promised and ballot < self.highest_promised:
            LOG.info(f"n{self.node_id}: rejected ACCEPT (ballot too low)")
            return
        
        with self._lock:
            if self.election_window_start:
                self.election_window_start = None
                self.highest_prepare_in_window = None
            
            self.pending_slots.add(slot)
            
            if self.normal_timer_start:
                LOG.info(f"n{self.node_id}: resetting normal timer")
            else:
                LOG.info(f"n{self.node_id}: starting normal timer for slot={slot}")
            
            self.normal_timer_start = time.time()
            
            self.highest_promised = ballot
            self.accepted[slot] = (seq, phase, ballot, value)
            self.leader_id = sender
        
        # Log ACCEPT to WAL
        if self.storage:
            try:
                record = {"type": "ACCEPT", "slot": slot, "seq": seq, "phase": phase, 
                         "ballot": ballot, "value": value, "ts": time.time()}
                self.storage.append_wal(record)
                self.storage.save_accepted(slot, seq, phase, ballot, value)
            except Exception:
                pass
        
        ack_msg = {
            "type": MT_ACCEPTED,
            "from": self.node_id,
            "to": sender,
            "slot": slot,
            "seq": seq,
            "phase": phase,
            "ballot": ballot
        }
        self.net.send(sender, ack_msg)

    def _on_accepted(self, msg: Message):
        to = msg.get("to")
        if to != self.node_id or not self.is_leader:
            return
        
        slot = msg.get("slot", msg.get("seq"))
        seq = msg.get("seq")
        phase = msg.get("phase")
        from_id = msg.get("from")
        
        self.accepted_acks.setdefault(slot, set()).add(from_id)
        
        ack_count = len(self.accepted_acks[slot])
        LOG.info(f"n{self.node_id}: LEADER received ACCEPTED slot={slot} from n{from_id} ({ack_count}/{self.config['quorum_size']})")
        
        if ack_count >= self.config["quorum_size"] and slot not in self.committed:
            proposed = self.proposed_values.get(slot)
            if proposed:
                seq, phase, value = proposed
            else:
                value = None
            
            if self.storage:
                try:
                    record = {"type": "COMMIT", "slot": slot, "seq": seq, "phase": phase, "value": value, "ts": time.time()}
                    self.storage.append_wal(record)
                except Exception:
                    pass
            
            commit_msg = {
                "type": MT_COMMIT,
                "from": self.node_id,
                "ballot": self.leader_ballot,
                "slot": slot,
                "seq": seq,
                "phase": phase,
                "value": value
            }
            LOG.info(f"n{self.node_id}: LEADER broadcasting COMMIT slot={slot} seq={seq} phase={phase}")
            self.cluster_broadcast(commit_msg)

    def _on_commit(self, msg: Message):
        slot = msg.get("slot", msg.get("seq"))
        seq = msg.get("seq")
        phase = msg.get("phase")
        value = msg.get("value")
        sender = msg.get("from")
        
        LOG.info(f"n{self.node_id}: received COMMIT slot={slot} seq={seq} phase={phase}")
        
        with self._lock:
            self.pending_slots.discard(slot)
            
            # Update leader ID from commit sender
            self.leader_id = sender
            
            # Stop timer if no more pending slots
            if len(self.pending_slots) == 0:
                self.normal_timer_start = None
            else:
                # Reset timer since we received a message from leader
                self.normal_timer_start = time.time()
        
        # Log COMMIT to WAL (all nodes, not just leader)
        if self.storage:
            try:
                record = {"type": "COMMIT", "slot": slot, "seq": seq, "phase": phase, "value": value, "ts": time.time()}
                self.storage.append_wal(record)
                self.storage.save_committed(slot, seq, phase, value)
            except Exception:
                pass
        
        if slot not in self.committed:
            self.committed[slot] = (seq, phase, value)
            self._try_apply()

    def _on_catchup_request(self, msg: Message):
        if not self.is_leader:
            return
        
        requester = msg.get("from")
        last_slot = msg.get("last_slot", msg.get("last_seq", 0))
        
        LOG.info(f"n{self.node_id}: received CATCHUP_REQUEST from n{requester}")
        
        missing_commits = []
        for slot in range(last_slot + 1, self.last_executed_slot + 1):
            if slot in self.committed:
                seq, phase, value = self.committed[slot]
                missing_commits.append((slot, seq, phase, value))
        
        if missing_commits:
            catchup_response = {
                "type": MT_CATCHUP_RESPONSE,
                "from": self.node_id,
                "commits": missing_commits
            }
            self.net.send(requester, catchup_response)

    def _on_catchup_response(self, msg: Message):
        commits = msg.get("commits", [])
        
        LOG.info(f"n{self.node_id}: received CATCHUP_RESPONSE with {len(commits)} commits")
        
        for entry in commits:
            if len(entry) == 4:
                slot, seq, phase, value = entry
            else:
                seq, value = entry
                slot = seq
                phase = None
            
            if slot not in self.committed:
                self.committed[slot] = (seq, phase, value)
        
        self._try_apply()

    def _try_apply(self):
        while True:
            next_slot = self.last_executed_slot + 1
            if next_slot not in self.committed:
                break
            
            seq, phase, value = self.committed[next_slot]
            LOG.info(f"n{self.node_id}: applying slot={next_slot} seq={seq} phase={phase}")
            
            try:
                self._apply_value(next_slot, seq, phase, value)
            except Exception:
                LOG.exception(f"n{self.node_id}: apply failed")
            
            for cb in self.learner_callbacks:
                try:
                    cb(next_slot, seq, phase, value)
                except Exception:
                    pass
            
            self.last_executed_slot = next_slot

    def _apply_value(self, slot: int, seq: int, phase: Optional[str], value: Any):
        client_id = None
        txn_id = None
        is_participant = False
        coordinator_node = None
        keys_locked = []
        
        if isinstance(value, dict):
            client_id = value.get("client_id")
            txn_id = value.get("txn_id")
            txn = value.get("txn", {})
            is_participant = value.get("is_participant", False)
            coordinator_node = value.get("coordinator_node")
            keys_locked = value.get("keys_locked", [])
        else:
            txn = value
        
        # Handle NO-OP
        if isinstance(txn, tuple) and txn and txn[0] == "NO-OP":
            LOG.info(f"n{self.node_id}: executed NO-OP for slot={slot}")
            # NO-OP: Only persist to storage on commit, not on accept/prepare
            if self.storage:
                try:
                    self.storage.save_committed(slot, seq, phase, ("NO-OP",))
                    self.storage.apply_commit(slot, seq, phase, ("NO-OP",), self.config.get("default_balance", 10))
                except Exception:
                    pass
            return
        
        # Extract transaction details
        if isinstance(txn, dict) and txn.get("type") == "WRITE":
            src = int(txn.get("from", 0))
            dst = int(txn.get("to", 0))
            amt = int(txn.get("amt", 0))
        else:
            src = dst = amt = 0
        
        default_bal = self.config.get("default_balance", 10)
        
        if phase == 'P':
            LOG.info(f"n{self.node_id}: executing 2PC PREPARE for slot={slot} seq={seq} txn_id={txn_id}")
            
            # Coordinator: Log to in-memory WAL but DON'T modify state
            if not is_participant and self._get_cluster_for_key(src) == self.cluster_id:
                src_bal = self.state.get(src, default_bal)
                new_bal = src_bal - amt
                
                # Log to in-memory WAL only - NO STATE CHANGE, NO DB WRITE
                self._log_wal(txn_id, src, src_bal, new_bal)
                LOG.info(f"n{self.node_id}: logged PREPARE to in-memory WAL for {src}: {src_bal} -> {new_bal} (NO state or DB change)")
            
            # Participant: just record, don't do anything
            elif is_participant:
                LOG.info(f"n{self.node_id}: participant PREPARE complete, waiting for COMMIT")
            
            # NO STORAGE WRITE FOR PREPARE PHASE
            
            # Mark coordinator's prepare as done
            if txn_id in self.pending_2pc and self.is_leader:
                state = self.pending_2pc[txn_id]
                state["coordinator_prepared"] = True
                if state.get("prepared_received"):
                    self._start_2pc_commit_phase(txn_id)
            
            # Participant: send PREPARED to coordinator
            if is_participant and self.is_leader and coordinator_node:
                self.net.send(coordinator_node, {
                    "type": MT_2PC_PREPARED,
                    "from": self.node_id,
                    "txn_id": txn_id
                })
            
            return
        
        elif phase == 'C':
            LOG.info(f"n{self.node_id}: executing 2PC COMMIT for slot={slot} seq={seq} txn_id={txn_id}")
            
            # Clear in-memory WAL - no longer need undo capability
            self._clear_wal(txn_id)
            
            # Coordinator: Apply the debit
            if not is_participant and self._get_cluster_for_key(src) == self.cluster_id:
                src_bal = self.state.get(src, default_bal)
                new_bal = src_bal - amt
                self.state[src] = new_bal
                LOG.info(f"n{self.node_id}: COMMIT - debited {src}: {src_bal} -> {new_bal}")
            
            # Participant: Apply the credit
            if is_participant and self._get_cluster_for_key(dst) == self.cluster_id:
                dst_bal = self.state.get(dst, default_bal)
                new_bal = dst_bal + amt
                self.state[dst] = new_bal
                LOG.info(f"n{self.node_id}: COMMIT - credited {dst}: {dst_bal} -> {new_bal}")
                
                # Release lock on receiver
                self._release_locks([dst], txn_id)
            
            # Release coordinator's lock on sender
            if not is_participant:
                self._release_locks([src], txn_id)
            
            # ONLY NOW PERSIST TO SQLITE - COMMIT PHASE ONLY
            if self.storage:
                self.storage.save_committed(slot, seq, phase, value)
                self.storage.apply_commit(slot, seq, phase, value, default_bal)
            
            # Mark coordinator as prepared for commit (for leader)
            if txn_id in self.pending_2pc and self.is_leader:
                state = self.pending_2pc[txn_id]
                state["coordinator_prepared"] = True
                if state.get("prepared_received"):
                    self._start_2pc_commit_phase(txn_id)
            
            return
            
        elif phase == 'A':
            LOG.info(f"n{self.node_id}: executing 2PC ABORT for slot={slot} seq={seq} txn_id={txn_id}")
            
            # Undo using in-memory WAL - restore any tentative changes
            self._undo_wal(txn_id)
            
            # Release locks
            if is_participant and dst:
                self._release_locks([dst], txn_id)
            elif src:
                self._release_locks([src], txn_id)
            
            # NO STORAGE WRITE FOR ABORT PHASE
            
            # Clean up participant state
            if txn_id in self.participant_2pc:
                self.participant_2pc.pop(txn_id, None)
            
            return
        
        LOG.info(f"n{self.node_id}: executing INTRA-SHARD for slot={slot} seq={seq}")
        
        if isinstance(txn, dict) and txn.get("type") == "WRITE":
            src_bal = self.state.get(src, default_bal)
            dst_bal = self.state.get(dst, default_bal)
            
            if src_bal >= amt:
                # ONLY CHANGE STATE HERE - this is the commit point
                self.state[src] = src_bal - amt
                self.state[dst] = dst_bal + amt
                result = "success"
                LOG.info(f"n{self.node_id}: COMMITTED intra-shard transfer {amt}: {src}({src_bal}->{src_bal-amt}) -> {dst}({dst_bal}->{dst_bal+amt})")
            else:
                result = "failed"
                LOG.info(f"n{self.node_id}: insufficient balance {src_bal} < {amt}")
            
            # Release locks
            self._release_locks(keys_locked if keys_locked else [src, dst], txn_id)
            
            # Clear from processing set
            self.processing_txns.discard(txn_id)
            
            # ONLY PERSIST TO SQLITE AFTER STATE CHANGE (THIS IS THE COMMIT)
            if self.storage:
                try:
                    self.storage.save_committed(slot, seq, phase, value)
                    applied, res = self.storage.apply_commit(slot, seq, phase, value, default_bal)
                except Exception as e:
                    LOG.error(f"n{self.node_id}: storage.apply_commit failed: {e}")
            
            # Send reply
            if self.is_leader and client_id:
                reply = {
                    "type": MT_REPLY,
                    "ballot": self.leader_ballot,
                    "client_id": client_id,
                    "timestamp": value.get("timestamp") if isinstance(value, dict) else None,
                    "result": result
                }
                self._send_reply(client_id, reply)
                self.last_reply[client_id] = (value.get("timestamp"), reply)

    def _send_reply(self, client_id: str, reply: Message):
        ts = reply.get("timestamp")
        if ts:
            self.last_reply[client_id] = (ts, reply)
        self.net.send_client(client_id, reply)

    def get_transaction_log(self) -> List[Dict[str, Any]]:
        if self.storage:
            return self.storage.get_transaction_log()
        return []

    def get_transaction_status(self, slot: int) -> str:
        if self.storage:
            return self.storage.get_transaction_status(slot)
        
        if slot in self.committed and slot <= self.last_executed_slot:
            return 'E'
        if slot in self.committed:
            return 'C'
        if slot in self.accepted:
            return 'A'
        return 'X'

    def get_newview_history(self) -> List[Dict[str, Any]]:
        if self.storage:
            return self.storage.get_newview_history()
        return []

    def get_balance(self, key: int) -> int:
        if self.storage:
            return self.storage.get_balance(key, self.config.get("default_balance", 10))
        return self.state.get(key, self.config.get("default_balance", 10))