"""
client.py (corrected)

Paxos client with timeout/retry logic for both READ and WRITE operations.
"""

import time
import logging
import threading
from typing import Dict, Any, Optional

LOG = logging.getLogger("client")


class PaxosClient:
    def __init__(self, client_id: str, network, config: Dict[str, Any]):
        self.client_id = client_id
        self.net = network
        self.config = config

        # Register with network
        self.net.register_client(self.client_id, self)

        # Statistics
        self.stats = {
            "sent": 0,
            "completed": 0,
            "failed": 0,
            "latencies": []
        }
        
        # Pending requests: key -> {event, start_time, reply}
        self.pending: Dict[str, Dict[str, Any]] = {}
        self._lock = threading.Lock()

    def send_request(self, node_id: int, txn: Dict[str, Any], wait: bool = False, timeout: Optional[float] = None) -> Optional[str]:
        """
        Send a WRITE request to a node (typically the leader).
        
        Args:
            node_id: Target node ID
            txn: Transaction dict (e.g., {"type": "WRITE", "from": X, "to": Y, "amt": Z})
            wait: Whether to wait for reply
            timeout: Timeout in seconds (defaults to config value)
        
        Returns:
            Request key if successful, None otherwise
        """
        ts = time.time()
        msg = {
            "type": "REQUEST",
            "client_id": self.client_id,
            "timestamp": ts,
            "txn": txn
        }
        key = f"{self.client_id}:{ts}"

        ev = threading.Event()
        with self._lock:
            self.pending[key] = {
                "start": time.time(),
                "event": ev,
                "reply": None
            }
            self.stats["sent"] += 1

        LOG.debug(f"{self.client_id}: sending REQUEST to n{node_id} txn={txn}")
        self.net.send(node_id, msg)

        if not wait:
            return key

        # Wait for reply with timeout
        if timeout is None:
            timeout = self.config.get("client_timeout_ms", 500) / 1000.0

        waited = ev.wait(timeout=timeout)
        
        with self._lock:
            entry = self.pending.pop(key, None)
            
        if not waited or not entry or not entry.get("reply"):
            LOG.warning(f"{self.client_id}: REQUEST timeout, retrying broadcast")
            # Retry by broadcasting to all nodes
            with self._lock:
                self.pending[key] = {
                    "start": time.time(),
                    "event": threading.Event(),
                    "reply": None
                }
            
            self.net.broadcast(msg)
            waited = self.pending[key]["event"].wait(timeout=timeout * 2)
            
            with self._lock:
                entry = self.pending.pop(key, None)
            
            if not waited or not entry or not entry.get("reply"):
                LOG.error(f"{self.client_id}: REQUEST failed after retry")
                with self._lock:
                    self.stats["failed"] += 1
                return None

        LOG.debug(f"{self.client_id}: REQUEST completed successfully")
        return key

    def send_read_request(self, txn_key: int, timeout: Optional[float] = None) -> Optional[Dict[str, Any]]:
        """
        Broadcast a READ request to all nodes and wait for first reply.
        
        Args:
            txn_key: Key/account ID to read
            timeout: Timeout in seconds
        
        Returns:
            Reply dict or None if timeout
        """
        if timeout is None:
            timeout = self.config.get("client_timeout_ms", 500) / 1000.0

        ts = time.time()
        msg = {
            "type": "REQUEST",
            "client_id": self.client_id,
            "timestamp": ts,
            "txn": {"type": "READ", "key": txn_key}
        }
        key = f"{self.client_id}:{ts}"

        ev = threading.Event()
        with self._lock:
            self.pending[key] = {
                "start": time.time(),
                "event": ev,
                "reply": None
            }
            self.stats["sent"] += 1

        LOG.debug(f"{self.client_id}: broadcasting READ key={txn_key}")
        self.net.broadcast(msg)

        waited = ev.wait(timeout=timeout)
        
        with self._lock:
            entry = self.pending.pop(key, None)
            reply = entry.get("reply") if entry else None

        if not waited or not reply:
            LOG.warning(f"{self.client_id}: READ timeout for key={txn_key}")
            with self._lock:
                self.stats["failed"] += 1
            return None

        LOG.debug(f"{self.client_id}: READ completed key={txn_key} value={reply.get('read_value')}")
        return reply

    def on_reply(self, reply: Dict[str, Any]):
        """
        Called by network when a reply is received.
        Matches pending request and signals waiting thread.
        """
        ts = reply.get("timestamp")
        key = f"{self.client_id}:{ts}"
        
        with self._lock:
            entry = self.pending.get(key)
            if not entry:
                LOG.debug(f"{self.client_id}: received unmatched reply (already processed)")
                return
            
            # Calculate latency
            latency_ms = (time.time() - entry["start"]) * 1000.0
            self.stats["latencies"].append(latency_ms)
            self.stats["completed"] += 1
            
            # Store reply and signal event
            entry["reply"] = reply
            entry["event"].set()
            
            LOG.debug(f"{self.client_id}: reply received latency={latency_ms:.2f}ms")

    def Performance(self) -> Dict[str, Any]:
        """Return performance statistics."""
        with self._lock:
            lat = self.stats["latencies"]
            sent = self.stats["sent"]
            completed = self.stats["completed"]
            failed = self.stats["failed"]
        
        if not lat:
            return {
                "sent": sent,
                "completed": completed,
                "failed": failed,
                "avg_ms": 0.0,
                "p50_ms": 0.0,
                "p95_ms": 0.0,
                "throughput": 0.0
            }
        
        sorted_lat = sorted(lat)
        avg = sum(lat) / len(lat)
        p50 = sorted_lat[len(sorted_lat) // 2]
        p95 = sorted_lat[int(len(sorted_lat) * 0.95)]
        
        # Throughput: completed requests per second
        total_time = sum(lat) / 1000.0  # Convert to seconds
        throughput = completed / total_time if total_time > 0 else 0
        
        return {
            "sent": sent,
            "completed": completed,
            "failed": failed,
            "avg_ms": avg,
            "p50_ms": p50,
            "p95_ms": p95,
            "throughput": throughput
        }