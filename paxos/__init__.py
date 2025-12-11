# paxos/__init__.py
from .paxos import PaxosNetwork, PaxosNode, config
from .paxos import MT_REQUEST, MT_ACCEPT, MT_COMMIT, MT_PREPARE, MT_PROMISE, MT_NEWVIEW
__all__ = ["PaxosNetwork", "PaxosNode", "config", "MT_REQUEST", "MT_ACCEPT", "MT_COMMIT", "MT_PREPARE", "MT_PROMISE", "MT_NEWVIEW"]
