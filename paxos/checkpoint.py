import hashlib
import json
import time
import logging
import threading
from typing import Dict, Any, Optional, Tuple, List

LOG = logging.getLogger("checkpoint")


class CheckpointManager:
    # Manage checkpoints for a Paxos node.
    def __init__(self, node_id: int, storage=None, checkpoint_interval: int = 100):
        # node and storage
        self.node_id = node_id
        self.storage = storage
        self.checkpoint_interval = checkpoint_interval

        # checkpoint state
        self.last_checkpoint_seq: int = 0
        self.last_checkpoint_digest: Optional[str] = None
        self.last_checkpoint_state: Optional[Dict[int, int]] = None
        self.last_checkpoint_time: Optional[float] = None

        # commit counter
        self.commits_since_checkpoint: int = 0

        self._lock = threading.Lock()

        # try load existing checkpoint
        if self.storage:
            self._load_checkpoint()

    # Load last checkpoint from storage
    def _load_checkpoint(self):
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

    # Return True if it's time to checkpoint
    def should_checkpoint(self) -> bool:
        with self._lock:
            return self.commits_since_checkpoint >= self.checkpoint_interval

    # Increment commit counter after applying a commit
    def record_commit(self, seq: int):
        with self._lock:
            self.commits_since_checkpoint += 1

    # Create and persist a checkpoint
    def create_checkpoint(self, seq: int, state: Dict[int, int]) -> Dict[str, Any]:
        with self._lock:
            digest = self._compute_digest(state)

            checkpoint = {
                "type": "CHECKPOINT",
                "seq": seq,
                "digest": digest,
                "state": state.copy(),
                "timestamp": time.time(),
                "from": self.node_id
            }

            # update local info
            self.last_checkpoint_seq = seq
            self.last_checkpoint_digest = digest
            self.last_checkpoint_state = state.copy()
            self.last_checkpoint_time = time.time()
            self.commits_since_checkpoint = 0

            # persist if possible
            if self.storage:
                try:
                    self.storage.save_checkpoint(checkpoint)
                except Exception as e:
                    LOG.error(f"n{self.node_id}: failed to persist checkpoint: {e}")

            LOG.info(f"n{self.node_id}: created checkpoint seq={seq} digest={digest[:16]}...")
            return checkpoint

    # Compute deterministic SHA-256 digest of state
    def _compute_digest(self, state: Dict[int, int]) -> str:
        sorted_items = sorted(state.items())
        state_str = json.dumps(sorted_items, separators=(",", ":"))
        digest = hashlib.sha256(state_str.encode()).hexdigest()
        return digest

    # Verify checkpoint digest matches provided state
    def verify_checkpoint(self, checkpoint: Dict[str, Any], state: Dict[int, int]) -> bool:
        expected_digest = checkpoint.get("digest")
        actual_digest = self._compute_digest(state)
        matches = expected_digest == actual_digest
        if not matches:
            LOG.warning(
                f"n{self.node_id}: checkpoint verification failed! "
                f"expected={expected_digest[:16]}... actual={actual_digest[:16]}..."
            )
        return matches

    # Handle a received checkpoint and prune logs
    def on_checkpoint_received(
        self,
        checkpoint: Dict[str, Any],
        accepted: Dict,
        committed: Dict,
        proposed_values: Dict = None,
        accepted_acks: Dict = None,
    ) -> Tuple[Dict, Dict]:
        checkpoint_seq = checkpoint.get("seq", 0)

        if checkpoint_seq <= self.last_checkpoint_seq:
            LOG.debug(f"n{self.node_id}: ignoring old checkpoint seq={checkpoint_seq}")
            return accepted, committed

        with self._lock:
            self.last_checkpoint_seq = checkpoint_seq
            self.last_checkpoint_digest = checkpoint.get("digest")
            self.last_checkpoint_state = checkpoint.get("state")
            self.last_checkpoint_time = time.time()

            if self.storage:
                try:
                    self.storage.save_checkpoint(checkpoint)
                except Exception as e:
                    LOG.error(f"n{self.node_id}: failed to persist received checkpoint: {e}")

        # prune logs up to checkpoint_seq
        pruned_accepted = {seq: val for seq, val in accepted.items() if seq > checkpoint_seq}
        pruned_committed = {seq: val for seq, val in committed.items() if seq > checkpoint_seq}

        # prune leader state if provided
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

    # Return checkpoint info for PROMISE messages
    def get_checkpoint_for_promise(self) -> Optional[Dict[str, Any]]:
        with self._lock:
            if self.last_checkpoint_seq > 0:
                return {
                    "checkpoint_seq": self.last_checkpoint_seq,
                    "checkpoint_digest": self.last_checkpoint_digest,
                }
        return None

    # Return checkpoint state for recovery
    def get_recovery_state(self) -> Tuple[int, Optional[Dict[int, int]]]:
        with self._lock:
            return self.last_checkpoint_seq, self.last_checkpoint_state

    # Return a small info dict
    def get_info(self) -> Dict[str, Any]:
        with self._lock:
            return {
                "last_checkpoint_seq": self.last_checkpoint_seq,
                "last_checkpoint_digest": self.last_checkpoint_digest[:16] + "..." if self.last_checkpoint_digest else None,
                "last_checkpoint_time": self.last_checkpoint_time,
                "commits_since_checkpoint": self.commits_since_checkpoint,
                "checkpoint_interval": self.checkpoint_interval,
            }


def add_checkpoint_storage_methods(storage_class):
    # Extend DurableStorage with checkpoint helpers

    def save_checkpoint(self, checkpoint: Dict[str, Any]) -> None:
        # Save a single checkpoint row (id = 1)
        with self._db_lock:
            c = self._conn.cursor()
            c.execute(
                """
                CREATE TABLE IF NOT EXISTS checkpoints (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    seq INTEGER NOT NULL,
                    digest TEXT NOT NULL,
                    state_json TEXT NOT NULL,
                    timestamp REAL NOT NULL
                );
                """
            )

            state_json = json.dumps(checkpoint.get("state", {}))
            c.execute(
                """
                INSERT OR REPLACE INTO checkpoints(id, seq, digest, state_json, timestamp)
                VALUES(1, ?, ?, ?, ?);
                """,
                (checkpoint["seq"], checkpoint["digest"], state_json, checkpoint.get("timestamp", time.time())),
            )

            self._conn.commit()

    def load_checkpoint(self) -> Optional[Dict[str, Any]]:
        # Load the single checkpoint row if present
        with self._db_lock:
            c = self._conn.cursor()
            c.execute("SELECT seq, digest, state_json, timestamp FROM checkpoints WHERE id = 1;")
            row = c.fetchone()
            if row:
                return {"seq": row[0], "digest": row[1], "state": json.loads(row[2]), "timestamp": row[3]}
        return None

    def prune_logs_before(self, checkpoint_seq: int) -> int:
        # Delete logs with seq <= checkpoint_seq and return how many rows removed
        pruned = 0
        with self._db_lock:
            c = self._conn.cursor()

            # these tables may or may not exist; if they don't, rowcount stays 0
            c.execute("DELETE FROM accepted_log WHERE seq <= ?;", (checkpoint_seq,))
            pruned += c.rowcount

            c.execute("DELETE FROM committed_log WHERE seq <= ?;", (checkpoint_seq,))
            pruned += c.rowcount

            # keep transaction history
            self._conn.commit()

        return pruned

    # attach methods
    storage_class.save_checkpoint = save_checkpoint
    storage_class.load_checkpoint = load_checkpoint
    storage_class.prune_logs_before = prune_logs_before


# checkpoint message type
MT_CHECKPOINT = "CHECKPOINT"
