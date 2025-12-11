import os
import json
import sqlite3
import threading
import time
from typing import Dict, Any, Tuple, Optional, List


class DurableStorage:
    def __init__(self, node_id: int, base_dir: str = "data"):
        self.node_id = node_id
        self.base_dir = base_dir
        self.node_dir = os.path.join(base_dir, f"node_{node_id}")
        os.makedirs(self.node_dir, exist_ok=True)
        
        self.wal_path = os.path.join(self.node_dir, "wal.log")
        self.db_path = os.path.join(self.node_dir, "state.db")
        
        self._wal_lock = threading.Lock()
        self._db_lock = threading.Lock()
        
        self._wal_fh = open(self.wal_path, "a+b", buffering=0)
        
        self._conn = sqlite3.connect(
            self.db_path,
            timeout=30,
            check_same_thread=False
        )
        self._conn.execute("PRAGMA journal_mode=WAL;")
        self._conn.execute("PRAGMA synchronous=NORMAL;")
        self._ensure_tables()

    def _ensure_tables(self):
        with self._db_lock:
            c = self._conn.cursor()
            
            c.execute("""
                CREATE TABLE IF NOT EXISTS balances (
                    key INTEGER PRIMARY KEY,
                    balance INTEGER NOT NULL
                );
            """)
            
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
            
            c.execute("""
                CREATE TABLE IF NOT EXISTS committed (
                    slot INTEGER PRIMARY KEY,
                    seq INTEGER NOT NULL,
                    phase TEXT,
                    value TEXT NOT NULL
                );
            """)
            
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
            
            self._conn.commit()

    def append_wal(self, record: Dict[str, Any]) -> None:
        line = (json.dumps(record, separators=(",", ":")) + "\n").encode("utf-8")
        with self._wal_lock:
            self._wal_fh.seek(0, 2)
            self._wal_fh.write(line)
            self._wal_fh.flush()
            os.fsync(self._wal_fh.fileno())

    def get_state_and_last_slot(self) -> Tuple[Dict[int, int], int, int]:
        with self._db_lock:
            c = self._conn.cursor()
            
            c.execute("SELECT key, balance FROM balances;")
            state: Dict[int, int] = {}
            for row in c.fetchall():
                state[int(row[0])] = int(row[1])
            
            c.execute("SELECT MAX(slot) FROM committed;")
            row = c.fetchone()
            last_slot = int(row[0]) if row and row[0] is not None else 0
            
            c.execute("SELECT MAX(seq) FROM committed;")
            row = c.fetchone()
            last_seq = int(row[0]) if row and row[0] is not None else 0
            
            return state, last_slot, last_seq

    def get_balance(self, key: int, default: int = 10) -> int:
        with self._db_lock:
            c = self._conn.cursor()
            c.execute("SELECT balance FROM balances WHERE key = ?;", (key,))
            row = c.fetchone()
            return int(row[0]) if row else default

    def save_accepted(self, slot: int, seq: int, phase: Optional[str], 
                      ballot: Tuple[int, int], value: Any) -> None:
        effective_seq = seq if seq is not None else 0
        with self._db_lock:
            c = self._conn.cursor()
            c.execute("""
                INSERT OR REPLACE INTO accepted(slot, seq, phase, ballot_epoch, ballot_node, value)
                VALUES(?, ?, ?, ?, ?, ?)
            """, (slot, effective_seq, phase, ballot[0], ballot[1], json.dumps(value)))
            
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
        effective_seq = seq if seq is not None else 0
        with self._db_lock:
            c = self._conn.cursor()
            c.execute("""
                INSERT OR REPLACE INTO committed(slot, seq, phase, value)
                VALUES(?, ?, ?, ?)
            """, (slot, effective_seq, phase, json.dumps(value)))
            
            c.execute("""
                UPDATE transaction_log SET status = 'C', committed_at = ? WHERE slot = ?
            """, (time.time(), slot))
            
            self._conn.commit()

    def load_committed(self) -> Dict[int, Tuple[int, Optional[str], Any]]:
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
        with self._db_lock:
            c = self._conn.cursor()
            
            result = "success"
            
            try:
                if isinstance(val, dict):
                    txn = val.get("txn", {})
                else:
                    txn = val
                
                if isinstance(txn, tuple) and txn and txn[0] == "NO-OP":
                    return True, "noop"
                
                if isinstance(txn, dict) and txn.get("type") == "WRITE":
                    src = int(txn.get("from"))
                    dst = int(txn.get("to"))
                    amt = int(txn.get("amt"))
                    
                    c.execute("SELECT balance FROM balances WHERE key = ?;", (src,))
                    row = c.fetchone()
                    if row is None:
                        c.execute("INSERT INTO balances(key, balance) VALUES(?,?)",
                                 (src, default_balance))
                        src_balance = default_balance
                    else:
                        src_balance = row[0]
                    
                    c.execute("SELECT balance FROM balances WHERE key = ?;", (dst,))
                    row = c.fetchone()
                    if row is None:
                        c.execute("INSERT INTO balances(key, balance) VALUES(?,?)",
                                 (dst, default_balance))
                        dst_balance = default_balance
                    else:
                        dst_balance = row[0]
                    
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
                else:
                    result = "unknown"
                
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
        pass

    def undo_2pc_transaction(self, txn_id: str) -> List[int]:
        return []

    def clear_2pc_wal(self, txn_id: str) -> None:
        pass

    def save_newview(self, ballot: Tuple[int, int], proposer: int, 
                     acceptlog: List[Any]) -> None:
        with self._db_lock:
            c = self._conn.cursor()
            c.execute("""
                INSERT INTO newview_history(ballot_epoch, ballot_node, proposer, acceptlog, created_at)
                VALUES(?, ?, ?, ?, ?)
            """, (ballot[0], ballot[1], proposer, json.dumps(acceptlog), time.time()))
            self._conn.commit()

    def get_newview_history(self) -> List[Dict[str, Any]]:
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
                cursor.execute("DELETE FROM accepted")
                cursor.execute("DELETE FROM committed")
                cursor.execute("DELETE FROM newview_history")
                cursor.execute("DELETE FROM transaction_log")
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