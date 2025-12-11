"""
Configurable Clusters Module for Project 3

This module provides configuration for variable cluster sizes and counts.
Allows users to configure the system with any number of clusters and nodes per cluster.

Example configurations:
- 3 clusters × 3 nodes = 9 nodes (default)
- 4 clusters × 5 nodes = 20 nodes
- 5 clusters × 3 nodes = 15 nodes
"""

from typing import Dict, List, Tuple, Optional
from dataclasses import dataclass, field
import math


@dataclass
class ClusterConfig:
    """Configuration for a distributed cluster system."""
    
    num_clusters: int = 3
    nodes_per_cluster: int = 3
    total_keys: int = 9000
    default_balance: int = 10
    
    # Derived values (computed in __post_init__)
    total_nodes: int = field(init=False)
    keys_per_cluster: int = field(init=False)
    cluster_ranges: Dict[int, Tuple[int, int]] = field(init=False, default_factory=dict)
    node_to_cluster: Dict[int, int] = field(init=False, default_factory=dict)
    cluster_to_nodes: Dict[int, List[int]] = field(init=False, default_factory=dict)
    
    def __post_init__(self):
        """Compute derived configuration values."""
        self.total_nodes = self.num_clusters * self.nodes_per_cluster
        self.keys_per_cluster = self.total_keys // self.num_clusters
        
        # Build cluster ranges (key ranges for each cluster)
        self.cluster_ranges = {}
        for c in range(1, self.num_clusters + 1):
            start = (c - 1) * self.keys_per_cluster + 1
            if c == self.num_clusters:
                # Last cluster takes remaining keys
                end = self.total_keys
            else:
                end = c * self.keys_per_cluster
            self.cluster_ranges[c] = (start, end)
        
        # Build node-to-cluster mapping
        self.node_to_cluster = {}
        self.cluster_to_nodes = {}
        for c in range(1, self.num_clusters + 1):
            self.cluster_to_nodes[c] = []
            for i in range(self.nodes_per_cluster):
                node_id = (c - 1) * self.nodes_per_cluster + i + 1
                self.node_to_cluster[node_id] = c
                self.cluster_to_nodes[c].append(node_id)
    
    def get_cluster_for_key(self, key: int) -> int:
        """Get cluster ID for a given key."""
        for cluster_id, (start, end) in self.cluster_ranges.items():
            if start <= key <= end:
                return cluster_id
        # Default to last cluster for out-of-range keys
        return self.num_clusters
    
    def get_cluster_for_node(self, node_id: int) -> int:
        """Get cluster ID for a given node."""
        return self.node_to_cluster.get(node_id, 1)
    
    def get_nodes_for_cluster(self, cluster_id: int) -> List[int]:
        """Get list of node IDs in a cluster."""
        return self.cluster_to_nodes.get(cluster_id, [])
    
    def get_leader_for_cluster(self, cluster_id: int) -> int:
        """Get default leader node ID for a cluster (first node)."""
        nodes = self.get_nodes_for_cluster(cluster_id)
        return nodes[0] if nodes else 1
    
    def get_quorum_size(self) -> int:
        """Get quorum size for Paxos (majority)."""
        return (self.nodes_per_cluster // 2) + 1
    
    def get_key_range_for_cluster(self, cluster_id: int) -> Tuple[int, int]:
        """Get the key range (start, end) for a cluster."""
        return self.cluster_ranges.get(cluster_id, (1, self.keys_per_cluster))
    
    def validate(self) -> Tuple[bool, str]:
        """Validate configuration. Returns (is_valid, error_message)."""
        if self.num_clusters < 1:
            return False, "Must have at least 1 cluster"
        if self.nodes_per_cluster < 1:
            return False, "Must have at least 1 node per cluster"
        if self.nodes_per_cluster < 3:
            return False, "Need at least 3 nodes per cluster for fault tolerance (f=1)"
        if self.total_keys < self.num_clusters:
            return False, "Must have at least as many keys as clusters"
        return True, ""
    
    def to_dict(self) -> Dict:
        """Convert config to dictionary for serialization."""
        return {
            "num_clusters": self.num_clusters,
            "nodes_per_cluster": self.nodes_per_cluster,
            "total_keys": self.total_keys,
            "default_balance": self.default_balance,
            "total_nodes": self.total_nodes,
            "keys_per_cluster": self.keys_per_cluster,
            "cluster_ranges": {k: list(v) for k, v in self.cluster_ranges.items()},
            "quorum_size": self.get_quorum_size()
        }
    
    @classmethod
    def from_dict(cls, d: Dict) -> 'ClusterConfig':
        """Create config from dictionary."""
        return cls(
            num_clusters=d.get("num_clusters", 3),
            nodes_per_cluster=d.get("nodes_per_cluster", 3),
            total_keys=d.get("total_keys", 9000),
            default_balance=d.get("default_balance", 10)
        )
    
    def __str__(self) -> str:
        """Human-readable string representation."""
        lines = [
            f"Cluster Configuration:",
            f"  Clusters: {self.num_clusters}",
            f"  Nodes per cluster: {self.nodes_per_cluster}",
            f"  Total nodes: {self.total_nodes}",
            f"  Total keys: {self.total_keys}",
            f"  Keys per cluster: {self.keys_per_cluster}",
            f"  Quorum size: {self.get_quorum_size()}",
            f"  Default balance: {self.default_balance}",
            "",
            "  Cluster layout:"
        ]
        for c in range(1, self.num_clusters + 1):
            start, end = self.cluster_ranges[c]
            nodes = self.cluster_to_nodes[c]
            lines.append(f"    C{c}: nodes {nodes}, keys [{start}-{end}]")
        return "\n".join(lines)


# Default configuration (matches project spec)
DEFAULT_CONFIG = ClusterConfig(
    num_clusters=3,
    nodes_per_cluster=3,
    total_keys=9000,
    default_balance=10
)


def create_config(num_clusters: int = 3, nodes_per_cluster: int = 3,
                  total_keys: int = 9000, default_balance: int = 10) -> ClusterConfig:
    """
    Create a new cluster configuration.
    
    Args:
        num_clusters: Number of clusters (default: 3)
        nodes_per_cluster: Nodes per cluster (default: 3)
        total_keys: Total number of keys/data items (default: 9000)
        default_balance: Default balance for new accounts (default: 10)
    
    Returns:
        ClusterConfig object
    
    Raises:
        ValueError: If configuration is invalid
    """
    config = ClusterConfig(
        num_clusters=num_clusters,
        nodes_per_cluster=nodes_per_cluster,
        total_keys=total_keys,
        default_balance=default_balance
    )
    is_valid, error = config.validate()
    if not is_valid:
        raise ValueError(f"Invalid configuration: {error}")
    return config


def get_shard_mapping(config: ClusterConfig) -> Dict[int, int]:
    """
    Get the shard mapping (key -> cluster) for a configuration.
    
    Returns a dict mapping each key to its cluster ID.
    For large key spaces, this returns a function-based mapping instead.
    """
    if config.total_keys > 100000:
        # For large key spaces, don't materialize the full mapping
        raise ValueError("Use config.get_cluster_for_key() for large key spaces")
    
    mapping = {}
    for key in range(1, config.total_keys + 1):
        mapping[key] = config.get_cluster_for_key(key)
    return mapping


def update_shard_mapping(config: ClusterConfig, moves: List[Tuple[int, int, int]]) -> Dict[int, int]:
    """
    Apply resharding moves to create new shard mapping.
    
    Args:
        config: Current cluster configuration
        moves: List of (key, from_cluster, to_cluster) tuples
    
    Returns:
        Updated shard mapping dict
    """
    # Start with default mapping
    mapping = {}
    for c in range(1, config.num_clusters + 1):
        start, end = config.cluster_ranges[c]
        for key in range(start, end + 1):
            mapping[key] = c
    
    # Apply moves
    for key, from_c, to_c in moves:
        if key in mapping:
            mapping[key] = to_c
    
    return mapping


# Example usage and testing
if __name__ == "__main__":
    # Test default config
    print("=== Default Configuration (3x3) ===")
    print(DEFAULT_CONFIG)
    print()
    
    # Test custom config
    print("=== Custom Configuration (4x5) ===")
    custom = create_config(num_clusters=4, nodes_per_cluster=5, total_keys=10000)
    print(custom)
    print()
    
    # Test key lookups
    print("=== Key Lookups ===")
    for key in [1, 2500, 3000, 3001, 5000, 6000, 6001, 9000]:
        c = custom.get_cluster_for_key(key)
        print(f"  Key {key} -> Cluster {c}")
    print()
    
    # Test node lookups
    print("=== Node Lookups ===")
    for node in range(1, custom.total_nodes + 1):
        c = custom.get_cluster_for_node(node)
        print(f"  Node {node} -> Cluster {c}")
