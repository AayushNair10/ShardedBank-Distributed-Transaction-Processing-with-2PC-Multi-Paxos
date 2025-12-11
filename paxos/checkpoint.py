"""
paxos/checkpoint.py

Checkpointing for Paxos consensus.

Checkpointing allows nodes to:
1. Periodically save system state (balances) with a digest
2. Discard old log entries (prepare, promise, accept, accepted, commit) 
   with sequence numbers <= checkpoint
3. Speed up recovery by loading from checkpoint instead of replaying all logs
4. Reduce memory usage by pruning old entries

Checkpoint Message Format:
    ⟨CHECKPOINT, n, d⟩
    - n: sequence number of the last request whose execution is reflected in state
    - d: digest (hash) of the state

Per the project spec:
- Leader generates checkpoint messages after every N committed requests
- When a node receives a checkpoint with seq n, it discards all messages with seq <= n
- During leader election, nodes include the latest checkpoint seq in their AcceptLog
- NEW-VIEW includes the highest checkpoint seq from the promise quorum
"""

import hashlib
import json
import time
import logging
import threading
from typing import Dict, Any, Optional, Tuple, List

LOG = logging.getLogger("checkpoint")


class CheckpointManager:
    """
    Manages checkpointing for a Paxos node.
    
    Responsibilities:
    - Create checkpoints periodically (every N commits)
    - Store checkpoint data
    - Prune old log entries
    - Provide checkpoint for recovery and leader election
    """
    
    def __init__(self, node_id: int, storage=None, checkpoint_interval: int = 100):
        """
        Args:
            node_id: ID of this node
            storage: DurableStorage instance for persistence
            checkpoint_interval: Number of commits between checkpoints
        """
        self.node_id = node_id
        self.storage = storage
        self.checkpoint_interval = checkpoint_interval
        
        # Current checkpoint state
        self.last_checkpoint_seq: int = 0
        self.last_checkpoint_digest: Optional[str] = None
        self.last_checkpoint_state: Optional[Dict[int, int]] = None
        self.last_checkpoint_time: Optional[float] = None
        
        # Track commits since last checkpoint
        self.commits_since_checkpoint: int = 0
        
        self._lock = threading.Lock()
        
        # Load existing checkpoint from storage
        if self.storage:
            self._load_checkpoint()
    
    def _load_checkpoint(self):
        """Load the latest checkpoint from storage."""
        try:
            checkpoint = self.storage.load_checkpoint()
            if checkpoint:
                self.last_checkpoint_seq = checkpoint.get("seq", 0)
                self.last_checkpoint_digest = checkpoint.get("digest")
                self.last_checkpoint_state = checkpoint.get("state")
                self.last_checkpoint_time = checkpoint.get("timestamp")
                LOG.info(f"n{self.node_id}: loaded checkpoint seq={self.last_checkpoint_seq}")
        except Exception as e:
            LOG.warning(f"n{self.node_id}: failed to load checkpoint: {e}")
    
    def should_checkpoint(self) -> bool:
        """Check if we should create a new checkpoint."""
        with self._lock:
            return self.commits_since_checkpoint >= self.checkpoint_interval
    
    def record_commit(self, seq: int):
        """Record that a commit was applied. Call after each commit execution."""
        with self._lock:
            self.commits_since_checkpoint += 1
    
    def create_checkpoint(self, seq: int, state: Dict[int, int]) -> Dict[str, Any]:
        """
        Create a new checkpoint.
        
        Args:
            seq: Sequence number of last executed request
            state: Current state (balances) to checkpoint
            
        Returns:
            Checkpoint message dict
        """
        with self._lock:
            # Compute digest of state
            digest = self._compute_digest(state)
            
            # Create checkpoint
            checkpoint = {
                "type": "CHECKPOINT",
                "seq": seq,
                "digest": digest,
                "state": state.copy(),  # Copy to avoid mutation
                "timestamp": time.time(),
                "from": self.node_id
            }
            
            # Update local state
            self.last_checkpoint_seq = seq
            self.last_checkpoint_digest = digest
            self.last_checkpoint_state = state.copy()
            self.last_checkpoint_time = time.time()
            self.commits_since_checkpoint = 0
            
            # Persist checkpoint
            if self.storage:
                try:
                    self.storage.save_checkpoint(checkpoint)
                except Exception as e:
                    LOG.error(f"n{self.node_id}: failed to persist checkpoint: {e}")
            
            LOG.info(f"n{self.node_id}: created checkpoint seq={seq} digest={digest[:16]}...")
            
            return checkpoint
    
    def _compute_digest(self, state: Dict[int, int]) -> str:
        """
        Compute a digest (hash) of the state.
        
        Uses SHA-256 for collision resistance.
        """
        # Sort keys for deterministic ordering
        sorted_items = sorted(state.items())
        state_str = json.dumps(sorted_items, separators=(",", ":"))
        
        digest = hashlib.sha256(state_str.encode()).hexdigest()
        return digest
    
    def verify_checkpoint(self, checkpoint: Dict[str, Any], state: Dict[int, int]) -> bool:
        """
        Verify that a checkpoint digest matches the given state.
        
        Args:
            checkpoint: Checkpoint message to verify
            state: State to verify against
            
        Returns:
            True if digest matches, False otherwise
        """
        expected_digest = checkpoint.get("digest")
        actual_digest = self._compute_digest(state)
        
        matches = expected_digest == actual_digest
        if not matches:
            LOG.warning(f"n{self.node_id}: checkpoint verification failed! "
                       f"expected={expected_digest[:16]}... actual={actual_digest[:16]}...")
        
        return matches
    
    def on_checkpoint_received(self, checkpoint: Dict[str, Any], 
                                accepted: Dict, committed: Dict,
                                proposed_values: Dict = None,
                                accepted_acks: Dict = None) -> Tuple[Dict, Dict]:
        """
        Process a received checkpoint message.
        
        Prunes log entries with seq <= checkpoint_seq.
        
        Args:
            checkpoint: Received checkpoint message
            accepted: Current accepted log (will be pruned)
            committed: Current committed log (will be pruned)
            proposed_values: Leader's proposed values (optional, will be pruned)
            accepted_acks: Leader's accepted acks (optional, will be pruned)
            
        Returns:
            Tuple of (pruned_accepted, pruned_committed)
        """
        checkpoint_seq = checkpoint.get("seq", 0)
        
        if checkpoint_seq <= self.last_checkpoint_seq:
            # This checkpoint is older than what we have
            LOG.debug(f"n{self.node_id}: ignoring old checkpoint seq={checkpoint_seq}")
            return accepted, committed
        
        with self._lock:
            # Update our checkpoint info
            self.last_checkpoint_seq = checkpoint_seq
            self.last_checkpoint_digest = checkpoint.get("digest")
            self.last_checkpoint_state = checkpoint.get("state")
            self.last_checkpoint_time = time.time()
            
            # Persist checkpoint
            if self.storage:
                try:
                    self.storage.save_checkpoint(checkpoint)
                except Exception as e:
                    LOG.error(f"n{self.node_id}: failed to persist received checkpoint: {e}")
        
        # Prune log entries with seq <= checkpoint_seq
        pruned_accepted = {seq: val for seq, val in accepted.items() if seq > checkpoint_seq}
        pruned_committed = {seq: val for seq, val in committed.items() if seq > checkpoint_seq}
        
        # Prune leader state if provided
        if proposed_values is not None:
            for seq in list(proposed_values.keys()):
                if seq <= checkpoint_seq:
                    del proposed_values[seq]
        
        if accepted_acks is not None:
            for seq in list(accepted_acks.keys()):
                if seq <= checkpoint_seq:
                    del accepted_acks[seq]
        
        pruned_count = len(accepted) - len(pruned_accepted) + len(committed) - len(pruned_committed)
        LOG.info(f"n{self.node_id}: applied checkpoint seq={checkpoint_seq}, pruned {pruned_count} entries")
        
        return pruned_accepted, pruned_committed
    
    def get_checkpoint_for_promise(self) -> Optional[Dict[str, Any]]:
        """
        Get checkpoint info to include in PROMISE message.
        
        Returns:
            Dict with checkpoint seq and digest, or None if no checkpoint
        """
        with self._lock:
            if self.last_checkpoint_seq > 0:
                return {
                    "checkpoint_seq": self.last_checkpoint_seq,
                    "checkpoint_digest": self.last_checkpoint_digest
                }
        return None
    
    def get_recovery_state(self) -> Tuple[int, Optional[Dict[int, int]]]:
        """
        Get checkpoint state for recovery.
        
        Returns:
            Tuple of (checkpoint_seq, checkpoint_state)
        """
        with self._lock:
            return self.last_checkpoint_seq, self.last_checkpoint_state
    
    def get_info(self) -> Dict[str, Any]:
        """Get checkpoint info for debugging."""
        with self._lock:
            return {
                "last_checkpoint_seq": self.last_checkpoint_seq,
                "last_checkpoint_digest": self.last_checkpoint_digest[:16] + "..." if self.last_checkpoint_digest else None,
                "last_checkpoint_time": self.last_checkpoint_time,
                "commits_since_checkpoint": self.commits_since_checkpoint,
                "checkpoint_interval": self.checkpoint_interval
            }


def add_checkpoint_storage_methods(storage_class):
    """
    Add checkpoint methods to DurableStorage class.
    Call this to extend storage with checkpoint capabilities.
    """
    
    def save_checkpoint(self, checkpoint: Dict[str, Any]) -> None:
        """Save a checkpoint to storage."""
        with self._db_lock:
            c = self._conn.cursor()
            c.execute("""
                CREATE TABLE IF NOT EXISTS checkpoints (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    seq INTEGER NOT NULL,
                    digest TEXT NOT NULL,
                    state_json TEXT NOT NULL,
                    timestamp REAL NOT NULL
                );
            """)
            
            state_json = json.dumps(checkpoint.get("state", {}))
            c.execute("""
                INSERT OR REPLACE INTO checkpoints(id, seq, digest, state_json, timestamp)
                VALUES(1, ?, ?, ?, ?);
            """, (checkpoint["seq"], checkpoint["digest"], state_json, checkpoint.get("timestamp", time.time())))
            
            self._conn.commit()
    
    def load_checkpoint(self) -> Optional[Dict[str, Any]]:
        """Load the latest checkpoint from storage."""
        with self._db_lock:
            c = self._conn.cursor()
            c.execute("""
                SELECT seq, digest, state_json, timestamp FROM checkpoints WHERE id = 1;
            """)
            row = c.fetchone()
            if row:
                return {
                    "seq": row[0],
                    "digest": row[1],
                    "state": json.loads(row[2]),
                    "timestamp": row[3]
                }
        return None
    
    def prune_logs_before(self, checkpoint_seq: int) -> int:
        """
        Prune all log entries with seq <= checkpoint_seq.
        Returns number of entries pruned.
        """
        pruned = 0
        with self._db_lock:
            c = self._conn.cursor()
            
            # Prune accepted_log
            c.execute("DELETE FROM accepted_log WHERE seq <= ?;", (checkpoint_seq,))
            pruned += c.rowcount
            
            # Prune committed_log
            c.execute("DELETE FROM committed_log WHERE seq <= ?;", (checkpoint_seq,))
            pruned += c.rowcount
            
            # Note: We keep applied_slots and transaction_log for history
            
            self._conn.commit()
        
        return pruned
    
    # Add methods to the class
    storage_class.save_checkpoint = save_checkpoint
    storage_class.load_checkpoint = load_checkpoint
    storage_class.prune_logs_before = prune_logs_before


# Message type for checkpoint
MT_CHECKPOINT = "CHECKPOINT"