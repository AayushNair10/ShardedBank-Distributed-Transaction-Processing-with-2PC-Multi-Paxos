import os
import sys
import time
import shutil
import random
import threading
import argparse
from typing import Dict, List, Set, Any, Optional

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from paxos.paxos import PaxosNode, PaxosNetwork, config
from paxos.storage import DurableStorage
from config_clusters import ClusterConfig
import csv_parse

import logging
logging.disable(logging.CRITICAL)

CLUSTER_CFG = ClusterConfig()

def get_cluster_for_key(key: int) -> int:
    return CLUSTER_CFG.get_cluster_for_key(key)

def get_leader_for_cluster(cluster_id: int) -> int:
    return CLUSTER_CFG.get_leader_for_cluster(cluster_id)


class ReshardingEngine:
    def __init__(self, cluster_cfg: ClusterConfig):
        self.cluster_cfg = cluster_cfg
        self.transaction_history: List[tuple] = []
        self.current_mapping: Dict[int, int] = {}
    
    def record_transaction(self, src: int, dst: int):
        self.transaction_history.append((src, dst))
    
    def compute_resharding(self) -> Dict[int, int]:
        if not self.transaction_history:
            return self.current_mapping.copy()
        
        from collections import defaultdict
        key_cluster_affinity = defaultdict(lambda: defaultdict(int))
        
        for src, dst in self.transaction_history[-1000:]:
            src_cluster = self.current_mapping.get(src, get_cluster_for_key(src))
            dst_cluster = self.current_mapping.get(dst, get_cluster_for_key(dst))
            
            if src_cluster != dst_cluster:
                key_cluster_affinity[src][dst_cluster] += 1
                key_cluster_affinity[dst][src_cluster] += 1
        
        new_mapping = self.current_mapping.copy()
        cluster_sizes = defaultdict(int)
        for key in range(1, self.cluster_cfg.total_keys + 1):
            cluster = new_mapping.get(key, get_cluster_for_key(key))
            cluster_sizes[cluster] += 1
        
        max_per_cluster = (self.cluster_cfg.total_keys // self.cluster_cfg.num_clusters) * 1.2
        
        for key, affinities in key_cluster_affinity.items():
            if not affinities:
                continue
            current = new_mapping.get(key, get_cluster_for_key(key))
            best_cluster = max(affinities.items(), key=lambda x: x[1])[0]
            
            if best_cluster != current and cluster_sizes[best_cluster] < max_per_cluster:
                new_mapping[key] = best_cluster
                cluster_sizes[current] -= 1
                cluster_sizes[best_cluster] += 1
        
        return new_mapping
    
    def apply_resharding(self, new_mapping: Dict[int, int], paxos_nodes: Dict[int, PaxosNode]) -> List[tuple]:
        moves = []
        for key, new_cluster in new_mapping.items():
            old_cluster = self.current_mapping.get(key, get_cluster_for_key(key))
            if new_cluster != old_cluster:
                moves.append((key, old_cluster, new_cluster))
                
                old_nodes = self.cluster_cfg.get_nodes_for_cluster(old_cluster)
                new_nodes = self.cluster_cfg.get_nodes_for_cluster(new_cluster)
                
                balance = None
                for node_id in old_nodes:
                    if node_id in paxos_nodes:
                        balance = paxos_nodes[node_id].state.get(key, config["default_balance"])
                        break
                
                if balance is not None:
                    for node_id in new_nodes:
                        if node_id in paxos_nodes:
                            paxos_nodes[node_id].state[key] = balance
        
        self.current_mapping = new_mapping
        return moves


class Benchmark:
    def __init__(self, num_keys: int = 9000, read_pct: float = 50.0,
                 cross_shard_pct: float = 20.0, skew: float = 0.0):
        self.num_keys = num_keys
        self.read_pct = read_pct
        self.cross_pct = cross_shard_pct
        self.skew = skew
        self.keys_per_cluster = num_keys // CLUSTER_CFG.num_clusters
    
    def _pick_key(self) -> int:
        if self.skew > 0 and random.random() < self.skew:
            return random.randint(1, max(1, int(self.num_keys * 0.1)))
        return random.randint(1, self.num_keys)
    
    def _pick_key_in_cluster(self, cluster: int) -> int:
        start = (cluster - 1) * self.keys_per_cluster + 1
        end = cluster * self.keys_per_cluster
        if self.skew > 0 and random.random() < self.skew:
            return random.randint(start, start + max(1, int(self.keys_per_cluster * 0.1)))
        return random.randint(start, end)
    
    def generate(self, n: int) -> List[Dict]:
        txns = []
        for _ in range(n):
            if random.random() * 100 < self.read_pct:
                txns.append({"type": "read", "key": self._pick_key()})
            else:
                if random.random() * 100 < self.cross_pct:
                    c1 = random.randint(1, CLUSTER_CFG.num_clusters)
                    c2 = random.choice([c for c in range(1, CLUSTER_CFG.num_clusters + 1) if c != c1])
                    src = self._pick_key_in_cluster(c1)
                    dst = self._pick_key_in_cluster(c2)
                else:
                    cluster = random.randint(1, CLUSTER_CFG.num_clusters)
                    src = self._pick_key_in_cluster(cluster)
                    dst = self._pick_key_in_cluster(cluster)
                    while dst == src:
                        dst = self._pick_key_in_cluster(cluster)
                txns.append({"type": "write", "from": src, "to": dst, "amt": random.randint(1, 5)})
        return txns


class SimpleClient:
    def __init__(self, client_id: str, net: PaxosNetwork):
        self.client_id = client_id
        self.net = net
        self.net.register_client(client_id, self)
        self.pending: Dict[str, Dict] = {}
        self._lock = threading.Lock()
        self.stats = {"sent": 0, "completed": 0, "failed": 0, "latencies": []}
        
        cluster_nodes = {}
        for cluster_id in range(1, CLUSTER_CFG.num_clusters + 1):
            cluster_nodes[cluster_id] = CLUSTER_CFG.get_nodes_for_cluster(cluster_id)
        self.cluster_nodes = cluster_nodes
    
    def send_transfer(self, leader: int, src: int, dst: int, amt: int, 
                      wait: bool = True, timeout: float = 5.0) -> Optional[Dict]:
        ts = time.time()
        req_key = f"{self.client_id}:{ts}"
        txn_id = req_key
        
        msg = {
            "type": "REQUEST",
            "client_id": self.client_id,
            "timestamp": ts,
            "txn": {"type": "WRITE", "from": src, "to": dst, "amt": amt},
            "txn_id": txn_id
        }
        
        ev = threading.Event()
        with self._lock:
            self.pending[req_key] = {"event": ev, "start": time.time(), "reply": None}
            self.stats["sent"] += 1
        
        self.net.send(leader, msg)
        
        if not wait:
            return None
        
        if ev.wait(timeout=timeout):
            with self._lock:
                entry = self.pending.pop(req_key, {})
                return entry.get("reply")
        else:
            src_cluster = get_cluster_for_key(src)
            nodes = self.cluster_nodes.get(src_cluster, [leader])
            
            for retry in range(3):
                for node_id in nodes:
                    if node_id != leader:
                        self.net.send(node_id, msg)
                
                if ev.wait(timeout=2.0):
                    with self._lock:
                        entry = self.pending.pop(req_key, {})
                        return entry.get("reply")
            
            with self._lock:
                self.pending.pop(req_key, None)
                self.stats["failed"] += 1
            return None
    
    def send_read(self, leader: int, key: int, timeout: float = 2.0) -> Optional[int]:
        ts = time.time()
        req_key = f"{self.client_id}:{ts}"
        
        msg = {
            "type": "REQUEST",
            "client_id": self.client_id,
            "timestamp": ts,
            "txn": {"type": "READ", "key": key}
        }
        
        ev = threading.Event()
        with self._lock:
            self.pending[req_key] = {"event": ev, "start": time.time(), "reply": None}
            self.stats["sent"] += 1
        
        self.net.send(leader, msg)
        
        if ev.wait(timeout=timeout):
            with self._lock:
                entry = self.pending.pop(req_key, {})
                reply = entry.get("reply", {})
                return reply.get("read_value")
        else:
            with self._lock:
                self.pending.pop(req_key, None)
                self.stats["failed"] += 1
            return None
    
    def on_reply(self, reply: Dict):
        ts = reply.get("timestamp")
        key = f"{self.client_id}:{ts}"
        
        with self._lock:
            entry = self.pending.get(key)
            if entry:
                latency = (time.time() - entry["start"]) * 1000
                self.stats["latencies"].append(latency)
                self.stats["completed"] += 1
                entry["reply"] = reply
                entry["event"].set()
    
    def clear_stats(self):
        with self._lock:
            self.stats = {"sent": 0, "completed": 0, "failed": 0, "latencies": []}
            self.pending.clear()


class FinalDriver:
    def __init__(self, csv_path: str = None, cluster_cfg: ClusterConfig = None):
        self.net = PaxosNetwork()
        self.paxos_nodes: Dict[int, PaxosNode] = {}
        self.clients: List[SimpleClient] = []
        self.csv_path = csv_path
        self.sets = []
        self.current_set_idx = 0
        self.base_data_dir = "data"
        self.cluster_cfg = cluster_cfg or CLUSTER_CFG
        self.resharding = ReshardingEngine(self.cluster_cfg)
        self.last_set_involved_keys: Set[int] = set()
        self._last_experiment_time = 0
        self._set_start_time = None
    
    def init_cluster(self):
        if os.path.exists(self.base_data_dir):
            shutil.rmtree(self.base_data_dir)
        os.makedirs(self.base_data_dir, exist_ok=True)
        
        for node_id in range(1, self.cluster_cfg.total_nodes + 1):
            cluster_id = self.cluster_cfg.get_cluster_for_node(node_id)
            cluster_nodes = self.cluster_cfg.get_nodes_for_cluster(cluster_id)
            storage = DurableStorage(node_id, base_dir=self.base_data_dir)
            node = PaxosNode(node_id, self.net, config, storage=storage,
                           cluster_id=cluster_id, cluster_nodes=cluster_nodes)
            self.paxos_nodes[node_id] = node
        
        for n in self.paxos_nodes.values():
            n.start()
        
        for cluster_id in range(1, self.cluster_cfg.num_clusters + 1):
            leader = self.cluster_cfg.get_leader_for_cluster(cluster_id)
            self.paxos_nodes[leader].set_leader(True, ballot=(1, leader))
        
        num_clients = max(10, self.cluster_cfg.total_nodes)
        for i in range(num_clients):
            client = SimpleClient(f"c{i+1}", self.net)
            self.clients.append(client)
        
        if self.csv_path:
            self.sets = csv_parse.parse_file(self.csv_path)
    
    def flush_state(self):
        self.net.flush_queues()
        
        for node in self.paxos_nodes.values():
            node.flush_state()
        
        for client in self.clients:
            client.clear_stats()
        
        for node in self.paxos_nodes.values():
            with node._lock:
                node.active = True
                node.normal_timer_start = None
                node.election_window_start = None
                node.pending_slots.clear()
        
        for cluster_id in range(1, self.cluster_cfg.num_clusters + 1):
            leader = self.cluster_cfg.get_leader_for_cluster(cluster_id)
            leader_node = self.paxos_nodes[leader]
            leader_node.set_leader(True, ballot=(1, leader))
            
            for node_id in self.cluster_cfg.get_nodes_for_cluster(cluster_id):
                if node_id != leader:
                    self.paxos_nodes[node_id].leader_id = leader
        
        self._last_experiment_time = 0
        self._set_start_time = time.time()
    
    def fail_node(self, node_id: int):
        if node_id in self.paxos_nodes:
            self.paxos_nodes[node_id].fail()
    
    def recover_node(self, node_id: int):
        if node_id in self.paxos_nodes:
            self.paxos_nodes[node_id].recover()
    
    def is_cross_shard(self, src: int, dst: int) -> bool:
        src_cluster = self.resharding.current_mapping.get(src, get_cluster_for_key(src))
        dst_cluster = self.resharding.current_mapping.get(dst, get_cluster_for_key(dst))
        return src_cluster != dst_cluster
    
    def process_set(self, set_data: Dict) -> Dict:
        self.flush_state()
        self.last_set_involved_keys.clear()
        
        live_nodes = set_data.get("live_nodes", list(range(1, self.cluster_cfg.total_nodes + 1)))
        
        for i in range(1, self.cluster_cfg.total_nodes + 1):
            if i not in live_nodes:
                self.fail_node(i)
        
        commands = set_data.get("commands", [])
        results = {"transfers": 0, "reads": 0, "fails": 0, "recovers": 0}
        
        client_idx = 0
        for cmd in commands:
            cmd_type = cmd.get("type")
            
            if cmd_type == "fail":
                self.fail_node(cmd.get("node"))
                results["fails"] += 1
                time.sleep(0.1)
                
            elif cmd_type == "recover":
                self.recover_node(cmd.get("node"))
                results["recovers"] += 1
                time.sleep(0.1)
                
            elif cmd_type == "read":
                key = cmd.get("key")
                cluster = self.resharding.current_mapping.get(key, get_cluster_for_key(key))
                leader = get_leader_for_cluster(cluster)
                self.last_set_involved_keys.add(key)
                
                client = self.clients[client_idx % len(self.clients)]
                client.send_read(leader, key)
                results["reads"] += 1
                client_idx += 1
                
            elif cmd_type == "transfer":
                src = cmd.get("from")
                dst = cmd.get("to")
                amt = cmd.get("amt")
                
                self.last_set_involved_keys.add(src)
                self.last_set_involved_keys.add(dst)
                self.resharding.record_transaction(src, dst)
                
                src_cluster = self.resharding.current_mapping.get(src, get_cluster_for_key(src))
                leader = get_leader_for_cluster(src_cluster)
                
                client = self.clients[client_idx % len(self.clients)]
                client.send_transfer(leader, src, dst, amt)
                
                results["transfers"] += 1
                client_idx += 1
                time.sleep(0.1)
        
        time.sleep(1.5)
        
        if self._set_start_time:
            self._last_experiment_time = time.time() - self._set_start_time
        
        return results
    
    def run_benchmark(self, n: int, read_pct: float, cross_pct: float, skew: float):
        self.flush_state()
        
        for i in range(1, self.cluster_cfg.total_nodes + 1):
            node = self.paxos_nodes[i]
            with node._lock:
                node.active = True
                node.normal_timer_start = None
                node.election_window_start = None
                node.pending_slots.clear()
            
            cluster_id = (i - 1) // 3 + 1
            leader_id = get_leader_for_cluster(cluster_id)
            if i != leader_id:
                node.leader_id = leader_id
        
        bench = Benchmark(num_keys=9000, read_pct=read_pct, 
                         cross_shard_pct=cross_pct, skew=skew)
        transactions = bench.generate(n)
        
        for client in self.clients:
            client.clear_stats()
        
        start_time = time.time()
        
        for i, txn in enumerate(transactions):
            client = self.clients[i % len(self.clients)]
            
            if txn["type"] == "read":
                key = txn["key"]
                cluster = self.resharding.current_mapping.get(key, get_cluster_for_key(key))
                leader = get_leader_for_cluster(cluster)
                client.send_read(leader, key, timeout=2.0)
            else:
                src = txn["from"]
                dst = txn["to"]
                amt = txn["amt"]
                src_cluster = self.resharding.current_mapping.get(src, get_cluster_for_key(src))
                leader = get_leader_for_cluster(src_cluster)
                client.send_transfer(leader, src, dst, amt, wait=False, timeout=5.0)
            
            delay = 0.01 if skew < 0.5 else 0.05
            if i % 10 == 0:
                time.sleep(delay)
        
        wait_time = min(max(n / 100, 2.0), 30.0)
        time.sleep(wait_time)
        
        elapsed = time.time() - start_time
        self._last_experiment_time = elapsed
        
        total_completed = sum(c.stats["completed"] for c in self.clients)
        total_failed = sum(c.stats["failed"] for c in self.clients)
        all_latencies = []
        for c in self.clients:
            all_latencies.extend(c.stats["latencies"])
        
        print(f"\nBenchmark Results")
        print(f"Transactions: {n}")
        print(f"Completed: {total_completed}")
        print(f"Failed: {total_failed}")
        print(f"Experiment Time: {elapsed:.2f}s")
        if elapsed > 0:
            print(f"Throughput: {total_completed/elapsed:.2f} TPS")
        
        if all_latencies:
            print(f"Avg Latency: {sum(all_latencies)/len(all_latencies):.2f} ms")
        print()
    
    def PrintDB(self):
        print(f"\nPrintDB - Modified Balances:")
        
        for node_id in range(1, self.cluster_cfg.total_nodes + 1):
            node = self.paxos_nodes[node_id]
            modified = {k: v for k, v in node.state.items() 
                       if v != config["default_balance"]}
            
            if modified:
                items = sorted(modified.items())
                mods = ", ".join(f"{k}:{v}" for k, v in items)
                print(f"  n{node_id}: {mods}")
            else:
                print(f"  n{node_id}: (no modifications)")
        print()
    
    def PrintBalance(self, key: int):
        cluster = self.resharding.current_mapping.get(key, get_cluster_for_key(key))
        nodes = self.cluster_cfg.get_nodes_for_cluster(cluster)
        
        balances = []
        for node_id in nodes:
            bal = self.paxos_nodes[node_id].state.get(key, config["default_balance"])
            balances.append(f"n{node_id}:{bal}")
        
        print(f"PrintBalance({key}): {', '.join(balances)}")
    
    def PrintInvolvedBalances(self):
        print(f"\nPrintInvolvedBalances - Balances of Clients in Last Test Set:")
        
        if not self.last_set_involved_keys:
            print("  (no transactions in last set)")
            print()
            return
        
        cluster_keys: Dict[int, List[int]] = {}
        for key in sorted(self.last_set_involved_keys):
            cluster = self.resharding.current_mapping.get(key, get_cluster_for_key(key))
            if cluster not in cluster_keys:
                cluster_keys[cluster] = []
            cluster_keys[cluster].append(key)
        
        for cluster_id in sorted(cluster_keys.keys()):
            keys = cluster_keys[cluster_id]
            nodes = self.cluster_cfg.get_nodes_for_cluster(cluster_id)
            
            print(f"\n  Cluster {cluster_id} (nodes {nodes}):")
            for key in keys:
                balances = []
                for node_id in nodes:
                    bal = self.paxos_nodes[node_id].state.get(key, config["default_balance"])
                    balances.append(f"n{node_id}:{bal}")
                print(f"    Key {key}: {', '.join(balances)}")
        
        print(f"\n  Total keys involved: {len(self.last_set_involved_keys)}")
        print()
    
    def PrintView(self):
        print(f"\nPrintView - NEW-VIEW Messages:")
        
        total = 0
        for node_id, node in self.paxos_nodes.items():
            for nv in node.new_view_history:
                total += 1
                ballot = nv.get("ballot")
                proposer = nv.get("proposer")
                log_size = len(nv.get("acceptlog", []))
                print(f"  n{node_id}: ballot={ballot} proposer={proposer} entries={log_size}")
        
        if total == 0:
            print("  (no NEW-VIEW messages)")
        print()
    
    def PrintReshard(self):
        try:
            new_mapping = self.resharding.compute_resharding()
            moves = self.resharding.apply_resharding(new_mapping, self.paxos_nodes)
            
            print(f"\nPrintReshard - Data Moves:")
            
            if moves:
                for key, old_cluster, new_cluster in moves[:50]:
                    print(f"  ({key}, c{old_cluster}, c{new_cluster})")
                if len(moves) > 50:
                    print(f"  ... and {len(moves) - 50} more moves")
                print(f"\nTotal moves: {len(moves)}")
            else:
                print("  (no moves needed)")
            print()
            
        except Exception as e:
            print(f"Resharding error: {e}")
    
    def Performance(self):
        print(f"\nPerformance Statistics:")
        
        total_sent = sum(c.stats["sent"] for c in self.clients)
        total_completed = sum(c.stats["completed"] for c in self.clients)
        total_failed = sum(c.stats["failed"] for c in self.clients)
        
        all_latencies = []
        for c in self.clients:
            all_latencies.extend(c.stats["latencies"])
        
        print(f"  Sent: {total_sent}")
        print(f"  Completed: {total_completed}")
        print(f"  Failed: {total_failed}")
        
        if self._last_experiment_time:
            print(f"  Experiment Time: {self._last_experiment_time:.2f}s")
            if self._last_experiment_time > 0 and total_completed > 0:
                print(f"  Throughput: {total_completed / self._last_experiment_time:.2f} TPS")
        
        if all_latencies:
            print(f"  Avg Latency: {sum(all_latencies) / len(all_latencies):.2f} ms")
        print()
    
    def run_interactive(self):
        print(f"\nProject 3: 2PC Multi-Cluster System")
        print(f"Test file: {self.csv_path}\n")
        
        self.init_cluster()
        
        while self.current_set_idx < len(self.sets):
            set_data = self.sets[self.current_set_idx]
            set_num = set_data.get("set_number", self.current_set_idx + 1)
            
            print(f"\nReady to process Set {set_num}")
            print(f"Live nodes: {set_data.get('live_nodes', [])}")
            print("Enter, PrintDB, PrintBalance <key>, PrintInvolvedBalances,")
            print("PrintView, PrintReshard, Performance, Benchmark <n> <read%> <cross%> <skew>, Skip, quit")
            
            try:
                cmd = input(">> ").strip()
            except EOFError:
                cmd = ""
            
            cmd_lower = cmd.lower()
            
            if cmd_lower == "" or cmd_lower == "continue":
                results = self.process_set(set_data)
                self.current_set_idx += 1
                
            elif cmd_lower == "skip":
                self.current_set_idx += 1
                
            elif cmd_lower == "printdb":
                self.PrintDB()
                
            elif cmd_lower.startswith("printbalance"):
                parts = cmd.split()
                if len(parts) >= 2:
                    try:
                        key = int(parts[1])
                        self.PrintBalance(key)
                    except ValueError:
                        print("Usage: PrintBalance <key>")
                else:
                    print("Usage: PrintBalance <key>")
                    
            elif cmd_lower == "printview":
                self.PrintView()
            
            elif cmd_lower == "printinvolvedbalances":
                self.PrintInvolvedBalances()
                
            elif cmd_lower == "printreshard":
                self.PrintReshard()
                
            elif cmd_lower == "performance":
                self.Performance()
                
            elif cmd_lower.startswith("benchmark"):
                parts = cmd.split()
                if len(parts) >= 5:
                    try:
                        n = int(parts[1])
                        read_pct = float(parts[2])
                        cross_pct = float(parts[3])
                        skew = float(parts[4])
                        self.run_benchmark(n, read_pct, cross_pct, skew)
                    except ValueError:
                        print("Usage: Benchmark <n> <read%> <cross%> <skew>")
                else:
                    print("Usage: Benchmark <n> <read%> <cross%> <skew>")
                    
            elif cmd_lower == "quit" or cmd_lower == "exit":
                print("Exiting...")
                return
                
            else:
                print(f"Unknown command: {cmd}")
        
        while True:
            print(f"\nAll test sets completed!")
            print("PrintDB, PrintBalance <key>, PrintInvolvedBalances, PrintView,")
            print("PrintReshard, Performance, Benchmark <n> <read%> <cross%> <skew>, quit")
            
            try:
                cmd = input(">> ").strip()
            except EOFError:
                break
            
            cmd_lower = cmd.lower()
            
            if cmd_lower == "" or cmd_lower == "continue":
                print("No sets left to process.")
                
            elif cmd_lower == "printdb":
                self.PrintDB()
                
            elif cmd_lower.startswith("printbalance"):
                parts = cmd.split()
                if len(parts) >= 2:
                    try:
                        key = int(parts[1])
                        self.PrintBalance(key)
                    except ValueError:
                        print("Usage: PrintBalance <key>")
                else:
                    print("Usage: PrintBalance <key>")
                    
            elif cmd_lower == "printview":
                self.PrintView()
            
            elif cmd_lower == "printinvolvedbalances":
                self.PrintInvolvedBalances()
                
            elif cmd_lower == "printreshard":
                self.PrintReshard()
                
            elif cmd_lower == "performance":
                self.Performance()
                
            elif cmd_lower.startswith("benchmark"):
                parts = cmd.split()
                if len(parts) >= 5:
                    try:
                        n = int(parts[1])
                        read_pct = float(parts[2])
                        cross_pct = float(parts[3])
                        skew = float(parts[4])
                        self.run_benchmark(n, read_pct, cross_pct, skew)
                    except ValueError:
                        print("Usage: Benchmark <n> <read%> <cross%> <skew>")
                else:
                    print("Usage: Benchmark <n> <read%> <cross%> <skew>")
                    
            elif cmd_lower == "quit" or cmd_lower == "exit":
                print("Exiting...")
                break
                
            else:
                print(f"Unknown command: {cmd}")
        
        for node in self.paxos_nodes.values():
            node.stop()


def parse_args():
    parser = argparse.ArgumentParser(description='Project 3: 2PC Multi-Cluster System')
    parser.add_argument('csv_file', nargs='?', default='test.csv', help='Test CSV file')
    parser.add_argument('-c', '--clusters', type=int, default=3, help='Number of clusters')
    parser.add_argument('-n', '--nodes-per-cluster', type=int, default=3, help='Nodes per cluster')
    parser.add_argument('-k', '--keys', type=int, default=9000, help='Total keys')
    parser.add_argument('-b', '--default-balance', type=int, default=10, help='Default balance')
    return parser.parse_args()


def main():
    args = parse_args()
    
    global CLUSTER_CFG
    CLUSTER_CFG = ClusterConfig(
        num_clusters=args.clusters,
        nodes_per_cluster=args.nodes_per_cluster,
        total_keys=args.keys,
        default_balance=args.default_balance
    )
    
    if args.clusters != 3 or args.nodes_per_cluster != 3:
        print(f"\nCluster Configuration:")
        print(f"  Clusters: {CLUSTER_CFG.num_clusters}")
        print(f"  Nodes per cluster: {CLUSTER_CFG.nodes_per_cluster}")
        print(f"  Total nodes: {CLUSTER_CFG.total_nodes}")
        print(f"  Total keys: {CLUSTER_CFG.total_keys}")
        print(f"  Keys per cluster: {CLUSTER_CFG.keys_per_cluster}")
        print()
    
    driver = FinalDriver(args.csv_file, CLUSTER_CFG)
    driver.run_interactive()


if __name__ == "__main__":
    main()
