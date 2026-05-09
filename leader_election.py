"""
Leader Election — Bully Algorithm (Fixed).

Bugs fixed vs v1:
  1. _declare_leader() was broadcasting to "http://0.0.0.0:port" for self —
     not routable from remote machines. Fix: all_nodes must contain the real
     external IP/hostname for every node, including self. The worker passes
     its --advertise-url so peers can actually reach it.

  2. Followers started the HEARTBEAT_TIMEOUT countdown from t=0, so they
     always timed out immediately after election and re-elected. Fix: seed
     _last_heartbeat[leader] = now() whenever we learn a new leader.

  3. _in_election flag was never released if an exception escaped, causing
     the node to hang. Fix: use try/finally.

  4. Election re-triggered on every heartbeat interval even when leader is
     already known and alive. Fix: only trigger if last heartbeat is stale.
"""

import threading
import logging
import time
import requests

logger = logging.getLogger(__name__)

ELECTION_TIMEOUT = 2.0    # seconds to wait for a higher-priority response
HEARTBEAT_INTERVAL = 3.0  # how often the leader sends heartbeats
HEARTBEAT_TIMEOUT = 10.0  # follower waits this long before re-electing


class LeaderElection:
    def __init__(self, node_id: str, priority: int, all_nodes: dict):
        """
        node_id   : unique id of this node, e.g. "node_5002"
        priority  : integer priority (higher wins). Use port number.
        all_nodes : {node_id: "http://<real-external-ip>:port"}
                    MUST contain real, routable URLs — NOT 0.0.0.0.
                    MUST include this node itself.
        """
        self.node_id = node_id
        self.priority = priority
        self.all_nodes = dict(all_nodes)
        self.leader = None
        self._lock = threading.Lock()
        self._in_election = False
        # Seed own timestamp so we don't immediately time out on startup
        self._last_heartbeat = {node_id: time.time()}
        self._running = False

    # ------------------------------------------------------------------ #
    #  Public API                                                           #
    # ------------------------------------------------------------------ #

    def start(self):
        self._running = True
        threading.Thread(target=self._heartbeat_loop, daemon=True).start()
        logger.info("[%s] LeaderElection started (priority=%d)", self.node_id, self.priority)

    def stop(self):
        self._running = False

    def start_election(self, reason="manual"):
        with self._lock:
            if self._in_election:
                return self.leader
            self._in_election = True

        logger.info("[%s] Starting election (%s)", self.node_id, reason)

        try:
            higher = {
                nid: url for nid, url in self.all_nodes.items()
                if self._priority_of(nid) > self.priority and nid != self.node_id
            }

            got_response = False
            for nid, url in higher.items():
                try:
                    r = requests.post(
                        f"{url}/election",
                        json={"from": self.node_id, "priority": self.priority},
                        timeout=ELECTION_TIMEOUT,
                    )
                    if r.status_code == 200:
                        got_response = True
                        logger.info("[%s] Higher node %s responded — deferring", self.node_id, nid)
                        break
                except Exception:
                    logger.debug("[%s] Could not reach higher node %s during election", self.node_id, nid)

            if not got_response:
                self._declare_leader()

        finally:
            with self._lock:
                self._in_election = False

        return self.leader

    def handle_election_message(self, from_id, from_priority):
        """Called when we receive an ELECTION message from a lower-priority node."""
        logger.info("[%s] Received ELECTION from %s", self.node_id, from_id)
        # Respond immediately (unblocks the sender), then run our own election
        threading.Thread(
            target=self.start_election,
            args=("received-election",),
            daemon=True,
        ).start()
        return {"ok": True, "node": self.node_id}

    def handle_leader_message(self, leader_id):
        """Called when a LEADER broadcast is received."""
        with self._lock:
            old = self.leader
            self.leader = leader_id
            # FIX 2: reset heartbeat timer so we don't immediately time out
            self._last_heartbeat[leader_id] = time.time()

        if old != leader_id:
            logger.info("[%s] New leader acknowledged: %s", self.node_id, leader_id)

    def record_heartbeat(self, from_id):
        """Called when a heartbeat arrives from the leader."""
        self._last_heartbeat[from_id] = time.time()

    def update_nodes(self, all_nodes):
        """Update peer list (e.g. after node join/leave)."""
        with self._lock:
            self.all_nodes = dict(all_nodes)

    # ------------------------------------------------------------------ #
    #  Internal                                                             #
    # ------------------------------------------------------------------ #

    def _declare_leader(self):
        """Set ourselves as leader and broadcast to all peers."""
        with self._lock:
            self.leader = self.node_id
            self._last_heartbeat[self.node_id] = time.time()

        logger.info("[%s] *** I am the LEADER — broadcasting ***", self.node_id)

        # FIX 1: broadcast to peers using their real external URL
        broadcast_failures = []
        for nid, url in self.all_nodes.items():
            if nid == self.node_id:
                continue
            try:
                r = requests.post(
                    f"{url}/leader",
                    json={"leader": self.node_id},
                    timeout=2.0,
                )
                if r.status_code == 200:
                    logger.info("[%s] Leader broadcast accepted by %s", self.node_id, nid)
                else:
                    broadcast_failures.append(nid)
            except Exception as e:
                broadcast_failures.append(nid)
                logger.warning("[%s] Leader broadcast to %s failed: %s", self.node_id, nid, e)

        if broadcast_failures:
            logger.warning(
                "[%s] Could not broadcast leader to: %s (they will learn via heartbeat)",
                self.node_id, broadcast_failures,
            )

    def _heartbeat_loop(self):
        """
        Leader: broadcasts heartbeat to all peers every HEARTBEAT_INTERVAL.
        Follower: triggers re-election if no heartbeat in HEARTBEAT_TIMEOUT.
        """
        # Wait a bit on startup so peers have time to come online
        time.sleep(HEARTBEAT_INTERVAL)

        while self._running:
            time.sleep(HEARTBEAT_INTERVAL)

            leader = self.leader  # snapshot

            if leader is None:
                self.start_election("no-leader")
                continue

            if leader == self.node_id:
                # We are the leader — send heartbeats to all peers
                for nid, url in list(self.all_nodes.items()):
                    if nid == self.node_id:
                        continue
                    try:
                        requests.post(
                            f"{url}/heartbeat",
                            json={"leader": self.node_id},
                            timeout=1.5,
                        )
                    except Exception:
                        pass

            else:
                # We are a follower — check if leader is still alive
                last = self._last_heartbeat.get(leader, 0)
                elapsed = time.time() - last
                if elapsed > HEARTBEAT_TIMEOUT:
                    logger.warning(
                        "[%s] Leader %s heartbeat lost (%.1fs ago) — starting election",
                        self.node_id, leader, elapsed,
                    )
                    with self._lock:
                        self.leader = None
                    self.start_election("leader-timeout")

    def _priority_of(self, node_id):
        try:
            return int(node_id.split("_")[-1])
        except ValueError:
            return hash(node_id) % 10000