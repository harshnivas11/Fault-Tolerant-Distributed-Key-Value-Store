"""
Consistent Hashing Ring with Virtual Nodes.

Each physical node gets VIRTUAL_NODES positions on the ring,
which improves load distribution and minimizes remapping when
nodes join/leave.
"""

import hashlib
import bisect
import logging

logger = logging.getLogger(__name__)

VIRTUAL_NODES = 150  # vnodes per physical node


class ConsistentHashRing:
    def __init__(self, virtual_nodes: int = VIRTUAL_NODES):
        self.virtual_nodes = virtual_nodes
        self._ring: dict[int, str] = {}   # hash_position -> node_id
        self._sorted_keys: list[int] = []  # sorted list of positions
        self._nodes: set[str] = set()

    # ------------------------------------------------------------------ #
    #  Internal helpers                                                     #
    # ------------------------------------------------------------------ #

    def _hash(self, key: str) -> int:
        return int(hashlib.sha256(key.encode()).hexdigest(), 16)

    def _vnode_key(self, node_id: str, replica: int) -> str:
        return f"{node_id}#vnode{replica}"

    # ------------------------------------------------------------------ #
    #  Node management                                                      #
    # ------------------------------------------------------------------ #

    def add_node(self, node_id: str) -> None:
        if node_id in self._nodes:
            return
        self._nodes.add(node_id)
        for i in range(self.virtual_nodes):
            pos = self._hash(self._vnode_key(node_id, i))
            self._ring[pos] = node_id
            bisect.insort(self._sorted_keys, pos)
        logger.info("Added node %s (%d vnodes)", node_id, self.virtual_nodes)

    def remove_node(self, node_id: str) -> None:
        if node_id not in self._nodes:
            return
        self._nodes.discard(node_id)
        for i in range(self.virtual_nodes):
            pos = self._hash(self._vnode_key(node_id, i))
            self._ring.pop(pos, None)
            idx = bisect.bisect_left(self._sorted_keys, pos)
            if idx < len(self._sorted_keys) and self._sorted_keys[idx] == pos:
                self._sorted_keys.pop(idx)
        logger.info("Removed node %s", node_id)

    # ------------------------------------------------------------------ #
    #  Lookup                                                               #
    # ------------------------------------------------------------------ #

    def get_node(self, key: str) -> str | None:
        """Return the primary node for a key."""
        if not self._sorted_keys:
            return None
        pos = self._hash(key)
        idx = bisect.bisect(self._sorted_keys, pos) % len(self._sorted_keys)
        return self._ring[self._sorted_keys[idx]]

    def get_nodes(self, key: str, n: int) -> list[str]:
        """Return up to n distinct physical nodes for replication."""
        if not self._sorted_keys:
            return []
        pos = self._hash(key)
        idx = bisect.bisect(self._sorted_keys, pos) % len(self._sorted_keys)

        seen: set[str] = set()
        result: list[str] = []
        total = len(self._sorted_keys)

        for i in range(total):
            ring_pos = self._sorted_keys[(idx + i) % total]
            node = self._ring[ring_pos]
            if node not in seen:
                seen.add(node)
                result.append(node)
            if len(result) == n:
                break
        return result

    # ------------------------------------------------------------------ #
    #  Introspection                                                        #
    # ------------------------------------------------------------------ #

    @property
    def nodes(self) -> list[str]:
        return sorted(self._nodes)

    def __len__(self) -> int:
        return len(self._nodes)

    def __repr__(self) -> str:
        return f"ConsistentHashRing(nodes={self.nodes}, vnodes={self.virtual_nodes})"