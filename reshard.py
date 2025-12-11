"""
Resharding Module for Distributed Transaction System

Implements hypergraph partitioning to minimize cross-shard transactions
while maintaining balanced cluster sizes.

Based on CSE 535 Project 3 requirements:
- Model transactions as hypergraph (vertices=keys, hyperedges=transactions)
- Partition vertices into k groups to minimize cross-partition hyperedges
- Maintain roughly equal partition sizes
"""

import logging
from typing import Dict, List, Tuple, Set, Optional
from collections import defaultdict
import random
import math

LOG = logging.getLogger(__name__)


class HypergraphPartitioner:
    """
    Hypergraph partitioner using the Kernighan-Lin/Fiduccia-Mattheyses approach.
    
    This implements the resharding algorithm described in the project:
    - Vertices represent data items (keys)
    - Hyperedges represent transactions (connecting src and dst keys)
    - Goal: partition vertices into k clusters to minimize cut hyperedges
    """
    
    def __init__(self, k: int = 3, epsilon: float = 0.03):
        """
        Initialize partitioner.
        
        Args:
            k: Number of partitions (clusters)
            epsilon: Maximum allowed imbalance (e.g., 0.03 = 3% imbalance allowed)
        """
        self.k = k
        self.epsilon = epsilon
    
    def partition(self, vertices: Set[int], hyperedges: List[Tuple[int, int]], 
                  initial_mapping: Optional[Dict[int, int]] = None) -> Dict[int, int]:
        """
        Partition vertices to minimize cut hyperedges.
        
        Args:
            vertices: Set of vertex IDs (data item keys)
            hyperedges: List of (src, dst) tuples representing transactions
            initial_mapping: Optional initial vertex->partition mapping
        
        Returns:
            Dict mapping vertex -> partition (1-indexed)
        """
        if not vertices:
            return {}
        
        vertices = set(vertices)
        n = len(vertices)
        
        if n <= self.k:
            # Not enough vertices, assign each to its own partition
            return {v: (i % self.k) + 1 for i, v in enumerate(sorted(vertices))}
        
        # Build adjacency structure for hyperedges
        # For 2-vertex hyperedges (our transactions), this is just edge adjacency
        adjacency = defaultdict(lambda: defaultdict(int))
        for src, dst in hyperedges:
            if src in vertices and dst in vertices:
                adjacency[src][dst] += 1
                adjacency[dst][src] += 1
        
        # Initialize partition mapping
        if initial_mapping:
            partition = {v: initial_mapping.get(v, self._default_partition(v)) 
                        for v in vertices}
        else:
            # Initial assignment: roughly balanced random or default
            partition = {v: self._default_partition(v) for v in vertices}
        
        # Calculate partition sizes
        sizes = self._get_partition_sizes(partition)
        max_size = math.ceil(n / self.k * (1 + self.epsilon))
        min_size = math.floor(n / self.k * (1 - self.epsilon))
        
        # FM-style refinement
        max_iterations = 50
        for iteration in range(max_iterations):
            improved = False
            
            # Calculate gain for each vertex move
            gains = []
            for v in vertices:
                current_part = partition[v]
                for target_part in range(1, self.k + 1):
                    if target_part == current_part:
                        continue
                    
                    # Check balance constraint
                    if sizes[target_part] >= max_size or sizes[current_part] <= min_size:
                        continue
                    
                    # Calculate gain (reduction in cut edges)
                    gain = self._calculate_gain(v, current_part, target_part, 
                                               partition, adjacency)
                    if gain > 0:
                        gains.append((gain, v, current_part, target_part))
            
            # Sort by gain (highest first)
            gains.sort(reverse=True)
            
            # Make best moves
            for gain, v, from_part, to_part in gains[:max(1, len(gains) // 10)]:
                # Re-check balance
                if sizes[to_part] >= max_size or sizes[from_part] <= min_size:
                    continue
                
                # Make move
                partition[v] = to_part
                sizes[from_part] -= 1
                sizes[to_part] += 1
                improved = True
            
            if not improved:
                break
        
        LOG.info(f"Hypergraph partitioning completed in {iteration + 1} iterations")
        return partition
    
    def _default_partition(self, key: int) -> int:
        """Get default partition based on range partitioning."""
        if key <= 3000:
            return 1
        elif key <= 6000:
            return 2
        else:
            return 3
    
    def _get_partition_sizes(self, partition: Dict[int, int]) -> Dict[int, int]:
        """Count vertices in each partition."""
        sizes = defaultdict(int)
        for p in partition.values():
            sizes[p] += 1
        return sizes
    
    def _calculate_gain(self, vertex: int, from_part: int, to_part: int,
                       partition: Dict[int, int], 
                       adjacency: Dict[int, Dict[int, int]]) -> int:
        """
        Calculate gain from moving vertex from from_part to to_part.
        
        Gain = (edges becoming internal) - (edges becoming external)
        """
        gain = 0
        
        for neighbor, weight in adjacency[vertex].items():
            neighbor_part = partition.get(neighbor, self._default_partition(neighbor))
            
            if neighbor_part == to_part:
                # Edge becomes internal (was cut, now not cut)
                gain += weight
            elif neighbor_part == from_part:
                # Edge becomes external (was internal, now cut)
                gain -= weight
        
        return gain


class ReshardingManager:
    """
    Manager for tracking transactions and computing resharding.
    """
    
    def __init__(self, num_clusters: int = 3, keys_per_cluster: int = 3000):
        self.num_clusters = num_clusters
        self.keys_per_cluster = keys_per_cluster
        self.transaction_history: List[Tuple[int, int]] = []
        
        # Current mapping (range-based initially)
        self.current_mapping: Dict[int, int] = {}
        for key in range(1, num_clusters * keys_per_cluster + 1):
            self.current_mapping[key] = self._get_default_cluster(key)
        
        self.partitioner = HypergraphPartitioner(k=num_clusters)
    
    def _get_default_cluster(self, key: int) -> int:
        """Get default cluster using range partitioning."""
        cluster = (key - 1) // self.keys_per_cluster + 1
        return min(cluster, self.num_clusters)
    
    def record_transaction(self, src: int, dst: int):
        """Record a transaction for resharding analysis."""
        self.transaction_history.append((src, dst))
    
    def get_cluster(self, key: int) -> int:
        """Get current cluster for a key."""
        return self.current_mapping.get(key, self._get_default_cluster(key))
    
    def compute_resharding(self) -> Dict[int, int]:
        """
        Compute optimal resharding using hypergraph partitioning.
        
        Returns:
            New key -> cluster mapping
        """
        if not self.transaction_history:
            LOG.info("No transaction history for resharding")
            return self.current_mapping.copy()
        
        # Get all keys involved in transactions
        involved_keys = set()
        for src, dst in self.transaction_history:
            involved_keys.add(src)
            involved_keys.add(dst)
        
        LOG.info(f"Computing resharding for {len(involved_keys)} keys "
                f"based on {len(self.transaction_history)} transactions")
        
        # Use custom hypergraph partitioner (no KaHyPar dependency)
        return self._compute_with_custom(involved_keys)
    
    def _compute_with_custom(self, involved_keys: Set[int]) -> Dict[int, int]:
        """Use custom hypergraph partitioner."""
        new_mapping = self.partitioner.partition(
            vertices=involved_keys,
            hyperedges=self.transaction_history,
            initial_mapping=self.current_mapping
        )
        
        # Merge with current mapping (for keys not involved)
        result = self.current_mapping.copy()
        result.update(new_mapping)
        return result
    
    def apply_resharding(self, new_mapping: Dict[int, int], 
                        nodes: Dict) -> List[Tuple[int, int, int]]:
        """
        Apply resharding by moving keys between clusters.
        
        Args:
            new_mapping: New key -> cluster mapping
            nodes: Dict of node_id -> PaxosNode
        
        Returns:
            List of (key, old_cluster, new_cluster) moves
        """
        moves = []
        
        for key, new_cluster in new_mapping.items():
            old_cluster = self.current_mapping.get(key, self._get_default_cluster(key))
            
            if new_cluster != old_cluster:
                # Get balance from old cluster leader
                old_leader = self._get_leader_for_cluster(old_cluster)
                if old_leader in nodes:
                    balance = nodes[old_leader].state.get(key, 10)  # Default 10
                else:
                    balance = 10
                
                # Update all nodes in new cluster
                new_nodes = self._get_nodes_for_cluster(new_cluster)
                for node_id in new_nodes:
                    if node_id in nodes:
                        nodes[node_id].state[key] = balance
                
                # Remove from old cluster (optional)
                old_nodes = self._get_nodes_for_cluster(old_cluster)
                for node_id in old_nodes:
                    if node_id in nodes:
                        nodes[node_id].state.pop(key, None)
                
                moves.append((key, old_cluster, new_cluster))
        
        # Update mapping
        self.current_mapping = new_mapping.copy()
        
        LOG.info(f"Applied {len(moves)} key moves")
        return moves
    
    def _get_leader_for_cluster(self, cluster_id: int) -> int:
        """Get leader node for a cluster."""
        return (cluster_id - 1) * 3 + 1  # n1, n4, n7
    
    def _get_nodes_for_cluster(self, cluster_id: int) -> List[int]:
        """Get all nodes in a cluster."""
        base = (cluster_id - 1) * 3 + 1
        return [base, base + 1, base + 2]
    
    def clear_history(self):
        """Clear transaction history (call at start of new test set)."""
        self.transaction_history.clear()
    
    def reset_mapping(self):
        """Reset to default range-based mapping."""
        for key in self.current_mapping:
            self.current_mapping[key] = self._get_default_cluster(key)


def get_cluster_for_key(key: int, mapping: Optional[Dict[int, int]] = None) -> int:
    """Get cluster for a key (convenience function)."""
    if mapping and key in mapping:
        return mapping[key]
    if key <= 3000:
        return 1
    elif key <= 6000:
        return 2
    else:
        return 3


def get_leader_for_cluster(cluster_id: int) -> int:
    """Get leader node ID for a cluster."""
    return (cluster_id - 1) * 3 + 1


# For testing
if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    
    # Test the partitioner
    manager = ReshardingManager()
    
    # Simulate some transactions
    # Cross-shard transactions that should suggest moving keys
    test_txns = [
        (100, 3100),  # C1 -> C2
        (100, 3100),
        (100, 3100),
        (200, 3200),  # C1 -> C2
        (200, 3200),
        (300, 6100),  # C1 -> C3
        (300, 6100),
        (3001, 6001), # C2 -> C3
        (3001, 6001),
        (3001, 6001),
    ]
    
    for src, dst in test_txns:
        manager.record_transaction(src, dst)
    
    new_mapping = manager.compute_resharding()
    
    # Check what moved
    for key in [100, 200, 300, 3001, 3100, 3200, 6001, 6100]:
        old = manager._get_default_cluster(key)
        new = new_mapping.get(key, old)
        if old != new:
            print(f"Key {key}: cluster {old} -> {new}")