

import os
import json
import sqlite3
import threading
import time
from typing import Dict, Any, Tuple, Optional, List


class DurableStorage:
    """
    Durable storage for Paxos node state.
    - WAL: Write-ahead log for crash recovery
    - SQLite DB: Balance state, applied slots, accepted/committed entries
    """
    
    def __init__(self, node_id: int, base_dir: str = "data"):
        self.node_id = node_id
        self.base_dir = base_dir
        self.node_dir = os.path.join(base_dir, f"node_{node_id}")
        os.makedirs(self.node_dir, exist_ok=True)
        
        self.wal_path = os.path.join(self.node_dir, "wal.log")
        self.db_path = os.path.join(self.node_dir, "state.db")
        
        self._wal_lock = threading.Lock()
        self._db_lock = threading.Lock()
        
        # Open WAL file
        self._wal_fh = open(self.wal_path, "a+b", buffering=0)
        
        # Connect to SQLite
        self._conn = sqlite3.connect(
            self.db_path,
            timeout=30,
            check_same_thread=False
        )
        self._conn.execute("PRAGMA journal_mode=WAL;")
        self._conn.execute("PRAGMA synchronous=NORMAL;")
        self._ensure_tables()

    def _ensure_tables(self):
        """Create tables if they don't exist."""
        with self._db_lock:
            c = self._conn.cursor()
            
            # Balances table
            c.execute("""
                CREATE TABLE IF NOT EXISTS balances (
                    key INTEGER PRIMARY KEY,
                    balance INTEGER NOT NULL
                );
            """)
            
            # Applied slots (with phase support)
            c.execute("""
                CREATE TABLE IF NOT EXISTS applied_slots (
                    slot INTEGER PRIMARY KEY,
                    seq INTEGER NOT NULL,
                    phase TEXT,
                    applied_at REAL NOT NULL,
                    result TEXT
                );
            """)
            
            # Accepted entries (for recovery)
            c.execute("""
                CREATE TABLE IF NOT EXISTS accepted (
                    slot INTEGER PRIMARY KEY,
                    seq INTEGER NOT NULL,
                    phase TEXT,
                    ballot_epoch INTEGER NOT NULL,
                    ballot_node INTEGER NOT NULL,
                    value TEXT NOT NULL
                );
            """)
            
            # Committed entries (for recovery)
            c.execute("""
                CREATE TABLE IF NOT EXISTS committed (
                    slot INTEGER PRIMARY KEY,
                    seq INTEGER NOT NULL,
                    phase TEXT,
                    value TEXT NOT NULL
                );
            """)
            
            # Paxos protocol state
            c.execute("""
                CREATE TABLE IF NOT EXISTS paxos_state (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                );
            """)
            
            # 2PC WAL for undo support
            c.execute("""
                CREATE TABLE IF NOT EXISTS wal_2pc (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    txn_id TEXT NOT NULL,
                    seq INTEGER NOT NULL,
                    key INTEGER NOT NULL,
                    old_balance INTEGER NOT NULL,
                    new_balance INTEGER NOT NULL,
                    created_at REAL NOT NULL
                );
            """)
            c.execute("CREATE INDEX IF NOT EXISTS idx_wal_2pc_txn ON wal_2pc(txn_id);")
            
            # NEW-VIEW history for PrintView
            c.execute("""
                CREATE TABLE IF NOT EXISTS newview_history (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    ballot_epoch INTEGER NOT NULL,
                    ballot_node INTEGER NOT NULL,
                    proposer INTEGER NOT NULL,
                    acceptlog TEXT NOT NULL,
                    created_at REAL NOT NULL
                );
            """)
            
            # Transaction log for PrintLog
            c.execute("""
                CREATE TABLE IF NOT EXISTS transaction_log (
                    slot INTEGER PRIMARY KEY,
                    seq INTEGER NOT NULL,
                    phase TEXT,
                    status TEXT NOT NULL,
                    txn TEXT,
                    created_at REAL NOT NULL,
                    committed_at REAL,
                    executed_at REAL
                );
            """)
            
            # Message log for complete audit trail
            c.execute("""
                CREATE TABLE IF NOT EXISTS message_log (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    timestamp REAL NOT NULL,
                    msg_type TEXT NOT NULL,
                    direction TEXT NOT NULL,
                    from_node INTEGER,
                    to_node INTEGER,
                    slot INTEGER,
                    seq INTEGER,
                    phase TEXT,
                    ballot_epoch INTEGER,
                    ballot_node INTEGER,
                    content TEXT
                );
            """)
            c.execute("CREATE INDEX IF NOT EXISTS idx_msg_log_type ON message_log(msg_type);")
            c.execute("CREATE INDEX IF NOT EXISTS idx_msg_log_slot ON message_log(slot);")
            
            self._conn.commit()

    def append_wal(self, record: Dict[str, Any]) -> None:
        """Append a record to the WAL and fsync."""
        line = (json.dumps(record, separators=(",", ":")) + "\n").encode("utf-8")
        with self._wal_lock:
            self._wal_fh.seek(0, 2)  # Seek to end
            self._wal_fh.write(line)
            self._wal_fh.flush()
            os.fsync(self._wal_fh.fileno())
    
    def log_message(self, msg_type: str, direction: str, msg: Dict[str, Any],
                    from_node: int = None, to_node: int = None) -> None:
        """
        Log a message to the message_log table for audit trail.
        
        Args:
            msg_type: Type of message (ACCEPT, COMMIT, PREPARE, etc.)
            direction: 'SENT' or 'RECEIVED'
            msg: The message dict
            from_node: Sender node ID
            to_node: Receiver node ID
        """
        try:
            with self._db_lock:
                c = self._conn.cursor()
                
                slot = msg.get("slot")
                seq = msg.get("seq")
                phase = msg.get("phase")
                ballot = msg.get("ballot", (None, None))
                ballot_epoch = ballot[0] if ballot else None
                ballot_node = ballot[1] if ballot else None
                
                c.execute("""
                    INSERT INTO message_log
                    (timestamp, msg_type, direction, from_node, to_node, 
                     slot, seq, phase, ballot_epoch, ballot_node, content)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                """, (
                    time.time(), msg_type, direction, from_node, to_node,
                    slot, seq, phase, ballot_epoch, ballot_node,
                    json.dumps(msg)
                ))
                self._conn.commit()
        except Exception as e:
            # Don't let logging failures crash the node
            pass
    
    def get_message_log(self, msg_type: str = None, limit: int = 100) -> List[Dict]:
        """Get messages from the log, optionally filtered by type."""
        with self._db_lock:
            c = self._conn.cursor()
            
            if msg_type:
                c.execute("""
                    SELECT timestamp, msg_type, direction, from_node, to_node,
                           slot, seq, phase, ballot_epoch, ballot_node, content
                    FROM message_log
                    WHERE msg_type = ?
                    ORDER BY id DESC LIMIT ?;
                """, (msg_type, limit))
            else:
                c.execute("""
                    SELECT timestamp, msg_type, direction, from_node, to_node,
                           slot, seq, phase, ballot_epoch, ballot_node, content
                    FROM message_log
                    ORDER BY id DESC LIMIT ?;
                """, (limit,))
            
            results = []
            for row in c.fetchall():
                results.append({
                    "timestamp": row[0],
                    "msg_type": row[1],
                    "direction": row[2],
                    "from_node": row[3],
                    "to_node": row[4],
                    "slot": row[5],
                    "seq": row[6],
                    "phase": row[7],
                    "ballot": (row[8], row[9]) if row[8] is not None else None,
                    "content": json.loads(row[10]) if row[10] else None
                })
            return results
    
    def get_state_and_last_slot(self) -> Tuple[Dict[int, int], int, int]:
        """
        Load current state from database.
        Returns (balance_dict, last_applied_slot, last_seq)
        """
        with self._db_lock:
            c = self._conn.cursor()
            
            # Load balances
            c.execute("SELECT key, balance FROM balances;")
            state: Dict[int, int] = {}
            for row in c.fetchall():
                state[int(row[0])] = int(row[1])
            
            # Get last applied slot
            c.execute("SELECT MAX(slot) FROM applied_slots;")
            row = c.fetchone()
            last_slot = int(row[0]) if row and row[0] is not None else 0
            
            # Get last seq
            c.execute("SELECT MAX(seq) FROM applied_slots;")
            row = c.fetchone()
            last_seq = int(row[0]) if row and row[0] is not None else 0
            
            return state, last_slot, last_seq
    
    def get_state_and_last_seq(self) -> Tuple[Dict[int, int], int]:
        """Backwards compatible method."""
        state, last_slot, last_seq = self.get_state_and_last_slot()
        return state, last_slot  # Return slot as "seq" for backwards compat
    
    def get_balance(self, key: int, default: int = 10) -> int:
        """Get balance for a specific key."""
        with self._db_lock:
            c = self._conn.cursor()
            c.execute("SELECT balance FROM balances WHERE key = ?;", (key,))
            row = c.fetchone()
            return int(row[0]) if row else default
    
    def save_paxos_state(self, state: Dict[str, Any]) -> None:
        """Save Paxos protocol state."""
        with self._db_lock:
            c = self._conn.cursor()
            for key, value in state.items():
                c.execute("""
                    INSERT OR REPLACE INTO paxos_state(key, value) VALUES(?, ?)
                """, (key, json.dumps(value)))
            self._conn.commit()
    
    def load_paxos_state(self) -> Dict[str, Any]:
        """Load Paxos protocol state."""
        with self._db_lock:
            c = self._conn.cursor()
            c.execute("SELECT key, value FROM paxos_state;")
            result = {}
            for row in c.fetchall():
                result[row[0]] = json.loads(row[1])
            return result
    
    def save_accepted(self, slot: int, seq: int, phase: Optional[str], 
                      ballot: Tuple[int, int], value: Any) -> None:
        """Save an accepted entry."""
        effective_seq = seq if seq is not None else 0
        with self._db_lock:
            c = self._conn.cursor()
            c.execute("""
                INSERT OR REPLACE INTO accepted(slot, seq, phase, ballot_epoch, ballot_node, value)
                VALUES(?, ?, ?, ?, ?, ?)
            """, (slot, effective_seq, phase, ballot[0], ballot[1], json.dumps(value)))
            
            # Also update transaction_log
            txn_str = None
            if isinstance(value, dict):
                txn = value.get("txn", {})
                if isinstance(txn, dict):
                    txn_str = json.dumps(txn)
            
            c.execute("""
                INSERT OR REPLACE INTO transaction_log(slot, seq, phase, status, txn, created_at)
                VALUES(?, ?, ?, 'A', ?, ?)
            """, (slot, effective_seq, phase, txn_str, time.time()))
            
            self._conn.commit()
    
    def load_accepted(self) -> Dict[int, Tuple[int, Optional[str], Tuple[int, int], Any]]:
        """Load all accepted entries."""
        with self._db_lock:
            c = self._conn.cursor()
            c.execute("SELECT slot, seq, phase, ballot_epoch, ballot_node, value FROM accepted;")
            result = {}
            for row in c.fetchall():
                slot = int(row[0])
                seq = int(row[1])
                phase = row[2]
                ballot = (int(row[3]), int(row[4]))
                value = json.loads(row[5])
                result[slot] = (seq, phase, ballot, value)
            return result
    
    def save_committed(self, slot: int, seq: int, phase: Optional[str], value: Any) -> None:
        """Save a committed entry."""
        effective_seq = seq if seq is not None else 0
        with self._db_lock:
            c = self._conn.cursor()
            c.execute("""
                INSERT OR REPLACE INTO committed(slot, seq, phase, value)
                VALUES(?, ?, ?, ?)
            """, (slot, effective_seq, phase, json.dumps(value)))
            
            # Update transaction_log status to committed
            c.execute("""
                UPDATE transaction_log SET status = 'C', committed_at = ? WHERE slot = ?
            """, (time.time(), slot))
            
            self._conn.commit()
    
    def load_committed(self) -> Dict[int, Tuple[int, Optional[str], Any]]:
        """Load all committed entries."""
        with self._db_lock:
            c = self._conn.cursor()
            c.execute("SELECT slot, seq, phase, value FROM committed;")
            result = {}
            for row in c.fetchall():
                slot = int(row[0])
                seq = int(row[1])
                phase = row[2]
                value = json.loads(row[3])
                result[slot] = (seq, phase, value)
            return result
    
    def apply_commit(self, slot: int, seq: int, phase: Optional[str], 
                     val: Any, default_balance: int = 10) -> Tuple[bool, str]:
        """
        Apply a committed entry to the database.
        Returns (applied: bool, result: str)
        """
        with self._db_lock:
            c = self._conn.cursor()
            
            # Check if already applied
            c.execute("SELECT 1 FROM applied_slots WHERE slot = ?;", (slot,))
            if c.fetchone():
                return False, "already_applied"
            
            result = "success"
            
            try:
                # Extract transaction
                if isinstance(val, dict):
                    txn = val.get("txn", {})
                else:
                    txn = val
                
                effective_seq = seq if seq is not None else 0
                
                # Handle NO-OP
                if isinstance(txn, tuple) and txn and txn[0] == "NO-OP":
                    c.execute("""
                        INSERT INTO applied_slots(slot, seq, phase, applied_at, result) 
                        VALUES(?,?,?,?,?)
                    """, (slot, effective_seq, phase, time.time(), "noop"))
                    self._conn.commit()
                    return True, "noop"
                
                # Handle WRITE transaction
                if isinstance(txn, dict) and txn.get("type") == "WRITE":
                    src = int(txn.get("from"))
                    dst = int(txn.get("to"))
                    amt = int(txn.get("amt"))
                    
                    # Get or initialize source balance
                    c.execute("SELECT balance FROM balances WHERE key = ?;", (src,))
                    row = c.fetchone()
                    if row is None:
                        c.execute("INSERT INTO balances(key, balance) VALUES(?,?)",
                                 (src, default_balance))
                        src_balance = default_balance
                    else:
                        src_balance = row[0]
                    
                    # Get or initialize destination balance
                    c.execute("SELECT balance FROM balances WHERE key = ?;", (dst,))
                    row = c.fetchone()
                    if row is None:
                        c.execute("INSERT INTO balances(key, balance) VALUES(?,?)",
                                 (dst, default_balance))
                        dst_balance = default_balance
                    else:
                        dst_balance = row[0]
                    
                    # Perform transfer if sufficient balance
                    if src_balance >= amt:
                        new_src = src_balance - amt
                        new_dst = dst_balance + amt
                        c.execute("UPDATE balances SET balance = ? WHERE key = ?",
                                 (new_src, src))
                        c.execute("UPDATE balances SET balance = ? WHERE key = ?",
                                 (new_dst, dst))
                        result = "success"
                    else:
                        result = "failed"
                    
                    # Mark as applied
                    c.execute("""
                        INSERT INTO applied_slots(slot, seq, phase, applied_at, result) 
                        VALUES(?,?,?,?,?)
                    """, (slot, effective_seq, phase, time.time(), result))
                else:
                    # Unknown transaction type: just mark applied
                    c.execute("""
                        INSERT INTO applied_slots(slot, seq, phase, applied_at, result) 
                        VALUES(?,?,?,?,?)
                    """, (slot, effective_seq, phase, time.time(), "unknown"))
                    result = "unknown"
                
                # Update transaction_log status to executed
                c.execute("""
                    UPDATE transaction_log SET status = 'E', executed_at = ? WHERE slot = ?
                """, (time.time(), slot))
                
                self._conn.commit()
                return True, result
                
            except Exception:
                self._conn.rollback()
                raise
    
    def log_2pc_prepare(self, txn_id: str, seq: int, key: int, 
                        old_balance: int, new_balance: int) -> None:
        """Log a 2PC prepare operation for potential undo."""
        with self._db_lock:
            c = self._conn.cursor()
            c.execute("""
                INSERT INTO wal_2pc(txn_id, seq, key, old_balance, new_balance, created_at)
                VALUES(?, ?, ?, ?, ?, ?)
            """, (txn_id, seq, key, old_balance, new_balance, time.time()))
            self._conn.commit()
    
    def undo_2pc_transaction(self, txn_id: str) -> List[int]:
        """
        Undo a 2PC transaction using WAL entries.
        Returns list of keys that were undone.
        """
        with self._db_lock:
            c = self._conn.cursor()
            
            # Get WAL entries for this transaction (in reverse order for undo)
            c.execute("""
                SELECT key, old_balance FROM wal_2pc 
                WHERE txn_id = ? ORDER BY id DESC
            """, (txn_id,))
            
            undone_keys = []
            for row in c.fetchall():
                key, old_balance = row
                c.execute("UPDATE balances SET balance = ? WHERE key = ?",
                         (old_balance, key))
                undone_keys.append(key)
            
            # Clear WAL entries
            c.execute("DELETE FROM wal_2pc WHERE txn_id = ?", (txn_id,))
            
            self._conn.commit()
            return undone_keys
    
    def clear_2pc_wal(self, txn_id: str) -> None:
        """Clear 2PC WAL entries after successful commit."""
        with self._db_lock:
            c = self._conn.cursor()
            c.execute("DELETE FROM wal_2pc WHERE txn_id = ?", (txn_id,))
            self._conn.commit()
    
    def get_pending_2pc_transactions(self) -> List[str]:
        """Get list of pending 2PC transaction IDs (for recovery)."""
        with self._db_lock:
            c = self._conn.cursor()
            c.execute("SELECT DISTINCT txn_id FROM wal_2pc;")
            return [row[0] for row in c.fetchall()]
    
    def save_newview(self, ballot: Tuple[int, int], proposer: int, 
                     acceptlog: List[Any]) -> None:
        """Save a NEW-VIEW message for PrintView."""
        with self._db_lock:
            c = self._conn.cursor()
            c.execute("""
                INSERT INTO newview_history(ballot_epoch, ballot_node, proposer, acceptlog, created_at)
                VALUES(?, ?, ?, ?, ?)
            """, (ballot[0], ballot[1], proposer, json.dumps(acceptlog), time.time()))
            self._conn.commit()
    
    def get_newview_history(self) -> List[Dict[str, Any]]:
        """Get NEW-VIEW history for PrintView."""
        with self._db_lock:
            c = self._conn.cursor()
            c.execute("""
                SELECT ballot_epoch, ballot_node, proposer, acceptlog, created_at 
                FROM newview_history ORDER BY created_at ASC
            """)
            result = []
            for row in c.fetchall():
                result.append({
                    "ballot": (row[0], row[1]),
                    "proposer": row[2],
                    "acceptlog": json.loads(row[3]),
                    "created_at": row[4]
                })
            return result
    
    def get_transaction_log(self) -> List[Dict[str, Any]]:
        """Get transaction log for PrintLog."""
        with self._db_lock:
            c = self._conn.cursor()
            c.execute("""
                SELECT slot, seq, phase, status, txn, created_at, committed_at, executed_at
                FROM transaction_log ORDER BY slot ASC
            """)
            result = []
            for row in c.fetchall():
                entry = {
                    "slot": row[0],
                    "seq": row[1],
                    "phase": row[2],
                    "status": row[3],
                    "txn": json.loads(row[4]) if row[4] else None,
                    "created_at": row[5],
                    "committed_at": row[6],
                    "executed_at": row[7]
                }
                result.append(entry)
            return result
    
    def get_transaction_status(self, slot: int) -> str:
        """Get status of a transaction (A/C/E/X)."""
        with self._db_lock:
            c = self._conn.cursor()
            c.execute("SELECT status FROM transaction_log WHERE slot = ?;", (slot,))
            row = c.fetchone()
            return row[0] if row else 'X'

    def flush_all(self):
        acquired = self._db_lock.acquire(timeout=5.0)
        if not acquired:
            return
        
        try:
            cursor = self._conn.cursor()
            try:
                cursor.execute("DELETE FROM balances")
                cursor.execute("DELETE FROM applied_slots")
                cursor.execute("DELETE FROM accepted")
                cursor.execute("DELETE FROM committed")
                cursor.execute("DELETE FROM paxos_state")
                cursor.execute("DELETE FROM wal_2pc")
                cursor.execute("DELETE FROM newview_history")
                cursor.execute("DELETE FROM transaction_log")
                cursor.execute("DELETE FROM message_log")
                self._conn.commit()
            except Exception:
                pass
            finally:
                cursor.close()
        finally:
            self._db_lock.release()
        
        with self._wal_lock:
            self._wal_fh.seek(0)
            self._wal_fh.truncate()

    def close(self):
        """Clean shutdown."""
        try:
            self._wal_fh.flush()
            os.fsync(self._wal_fh.fileno())
            self._wal_fh.close()
        except Exception:
            pass
        
        try:
            self._conn.close()
        except Exception:
            pass