import logging
from typing import Dict, List, Tuple, Set, Optional
from collections import defaultdict
import random
import math

LOG = logging.getLogger(__name__)

# Partition vertices into k clusters using a greedy/FM-style refinement.
class HypergraphPartitioner:
    def __init__(self, k: int = 3, epsilon: float = 0.03):
        # k = number of partitions, epsilon = allowed imbalance fraction
        self.k = k
        self.epsilon = epsilon

    # vertices: set of keys, hyperedges: list of (src, dst) transactions
    def partition(
        self,
        vertices: Set[int],
        hyperedges: List[Tuple[int, int]],
        initial_mapping: Optional[Dict[int, int]] = None,
    ) -> Dict[int, int]:
        # handle empty input
        if not vertices:
            return {}

        vertices = set(vertices)
        n = len(vertices)

        # if few vertices, just assign deterministically
        if n <= self.k:
            return {v: (i % self.k) + 1 for i, v in enumerate(sorted(vertices))}

        # build adjacency counts for pair edges
        adjacency = defaultdict(lambda: defaultdict(int))
        for src, dst in hyperedges:
            if src in vertices and dst in vertices:
                adjacency[src][dst] += 1
                adjacency[dst][src] += 1

        # initial partition (use provided mapping or default range)
        if initial_mapping:
            partition = {v: initial_mapping.get(v, self._default_partition(v)) for v in vertices}
        else:
            partition = {v: self._default_partition(v) for v in vertices}

        # partition sizes and balance bounds
        sizes = self._get_partition_sizes(partition)
        max_size = math.ceil(n / self.k * (1 + self.epsilon))
        min_size = math.floor(n / self.k * (1 - self.epsilon))

        # FM-style local refinement
        max_iterations = 50
        for iteration in range(max_iterations):
            improved = False

            # compute candidate gains
            gains = []
            for v in vertices:
                current_part = partition[v]
                for target_part in range(1, self.k + 1):
                    if target_part == current_part:
                        continue

                    # balance check
                    if sizes[target_part] >= max_size or sizes[current_part] <= min_size:
                        continue

                    gain = self._calculate_gain(v, current_part, target_part, partition, adjacency)
                    if gain > 0:
                        gains.append((gain, v, current_part, target_part))

            # apply top moves
            gains.sort(reverse=True)
            for gain, v, from_part, to_part in gains[: max(1, len(gains) // 10)]:
                if sizes[to_part] >= max_size or sizes[from_part] <= min_size:
                    continue

                partition[v] = to_part
                sizes[from_part] -= 1
                sizes[to_part] += 1
                improved = True

            if not improved:
                break

        LOG.info(f"Hypergraph partitioning completed in {iteration + 1} iterations")
        return partition

    # default partition by range
    def _default_partition(self, key: int) -> int:
        if key <= 3000:
            return 1
        elif key <= 6000:
            return 2
        else:
            return 3

    # count vertices per partition
    def _get_partition_sizes(self, partition: Dict[int, int]) -> Dict[int, int]:
        sizes = defaultdict(int)
        for p in partition.values():
            sizes[p] += 1
        return sizes

    # gain = edges that become internal - edges that become external
    def _calculate_gain(
        self,
        vertex: int,
        from_part: int,
        to_part: int,
        partition: Dict[int, int],
        adjacency: Dict[int, Dict[int, int]],
    ) -> int:
        gain = 0
        for neighbor, weight in adjacency[vertex].items():
            neighbor_part = partition.get(neighbor, self._default_partition(neighbor))
            if neighbor_part == to_part:
                gain += weight
            elif neighbor_part == from_part:
                gain -= weight
        return gain


# Manager to record transactions and run resharding when needed.
class ReshardingManager:
    def __init__(self, num_clusters: int = 3, keys_per_cluster: int = 3000):
        self.num_clusters = num_clusters
        self.keys_per_cluster = keys_per_cluster
        self.transaction_history: List[Tuple[int, int]] = []

        # start with range-based mapping
        self.current_mapping: Dict[int, int] = {}
        for key in range(1, num_clusters * keys_per_cluster + 1):
            self.current_mapping[key] = self._get_default_cluster(key)

        self.partitioner = HypergraphPartitioner(k=num_clusters)

    # default cluster by range
    def _get_default_cluster(self, key: int) -> int:
        cluster = (key - 1) // self.keys_per_cluster + 1
        return min(cluster, self.num_clusters)

    # record a transaction
    def record_transaction(self, src: int, dst: int):
        self.transaction_history.append((src, dst))

    # get cluster for a key using current mapping
    def get_cluster(self, key: int) -> int:
        return self.current_mapping.get(key, self._get_default_cluster(key))

    # compute a new mapping using hypergraph partitioning
    def compute_resharding(self) -> Dict[int, int]:
        if not self.transaction_history:
            LOG.info("No transaction history for resharding")
            return self.current_mapping.copy()

        involved_keys = set()
        for src, dst in self.transaction_history:
            involved_keys.add(src)
            involved_keys.add(dst)

        LOG.info(
            f"Computing resharding for {len(involved_keys)} keys based on {len(self.transaction_history)} transactions"
        )

        return self._compute_with_custom(involved_keys)

    # use the built-in partitioner
    def _compute_with_custom(self, involved_keys: Set[int]) -> Dict[int, int]:
        new_mapping = self.partitioner.partition(
            vertices=involved_keys, hyperedges=self.transaction_history, initial_mapping=self.current_mapping
        )
        result = self.current_mapping.copy()
        result.update(new_mapping)
        return result

    # apply key moves to node state (nodes: dict node_id -> PaxosNode)
    def apply_resharding(self, new_mapping: Dict[int, int], nodes: Dict) -> List[Tuple[int, int, int]]:
        moves = []
        for key, new_cluster in new_mapping.items():
            old_cluster = self.current_mapping.get(key, self._get_default_cluster(key))
            if new_cluster != old_cluster:
                old_leader = self._get_leader_for_cluster(old_cluster)
                if old_leader in nodes:
                    balance = nodes[old_leader].state.get(key, 10)
                else:
                    balance = 10

                new_nodes = self._get_nodes_for_cluster(new_cluster)
                for node_id in new_nodes:
                    if node_id in nodes:
                        nodes[node_id].state[key] = balance

                old_nodes = self._get_nodes_for_cluster(old_cluster)
                for node_id in old_nodes:
                    if node_id in nodes:
                        nodes[node_id].state.pop(key, None)

                moves.append((key, old_cluster, new_cluster))

        self.current_mapping = new_mapping.copy()
        LOG.info(f"Applied {len(moves)} key moves")
        return moves

    # leader for a cluster (default)
    def _get_leader_for_cluster(self, cluster_id: int) -> int:
        return (cluster_id - 1) * 3 + 1

    # nodes in a cluster
    def _get_nodes_for_cluster(self, cluster_id: int) -> List[int]:
        base = (cluster_id - 1) * 3 + 1
        return [base, base + 1, base + 2]

    # clear recorded transactions
    def clear_history(self):
        self.transaction_history.clear()

    # reset mapping to default ranges
    def reset_mapping(self):
        for key in self.current_mapping:
            self.current_mapping[key] = self._get_default_cluster(key)


# convenience functions
def get_cluster_for_key(key: int, mapping: Optional[Dict[int, int]] = None) -> int:
    if mapping and key in mapping:
        return mapping[key]
    if key <= 3000:
        return 1
    elif key <= 6000:
        return 2
    else:
        return 3


def get_leader_for_cluster(cluster_id: int) -> int:
    return (cluster_id - 1) * 3 + 1


# quick test harness
if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)

    manager = ReshardingManager()

    # sample cross-shard transactions to nudge the partitioner
    test_txns = [
        (100, 3100),
        (100, 3100),
        (100, 3100),
        (200, 3200),
        (200, 3200),
        (300, 6100),
        (300, 6100),
        (3001, 6001),
        (3001, 6001),
        (3001, 6001),
    ]

    for src, dst in test_txns:
        manager.record_transaction(src, dst)

    new_mapping = manager.compute_resharding()

    # show moved keys
    for key in [100, 200, 300, 3001, 3100, 3200, 6001, 6100]:
        old = manager._get_default_cluster(key)
        new = new_mapping.get(key, old)
        if old != new:
            print(f"Key {key}: cluster {old} -> {new}")