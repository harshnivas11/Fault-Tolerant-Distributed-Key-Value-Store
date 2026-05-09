"""
KV Store Worker Node (Storage Server)
======================================
Each worker node:
  - Stores key-value pairs in memory
  - Exposes a REST API for local GET / PUT / DELETE
  - Participates in leader election
  - Accepts replication writes from coordinator
  - Reports health status

Run (single machine):
    python worker.py --node-id node_5001 --port 5001

Run (across physical machines) — the KEY fix:
    python worker.py --node-id node_5002 --port 5002 \
        --advertise-url http://192.168.1.20:5002 \
        --peers node_5001=http://192.168.1.10:5001,node_5003=http://192.168.1.30:5003

--advertise-url  is how OTHER machines reach THIS node.
                 If omitted, defaults to http://localhost:port (single-machine only).
"""

import argparse
import logging
import threading
import time
import sys
import os

from flask import Flask, request, jsonify

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from leader_election import LeaderElection

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
)
logger = logging.getLogger("worker")


class StorageNode:
    """In-memory key-value store with versioning."""

    def __init__(self):
        self._store = {}   # key -> {value, version, timestamp}
        self._lock = threading.RLock()

    def put(self, key, value, version=None):
        with self._lock:
            current_version = self._store.get(key, {}).get("version", 0)
            new_version = version if version is not None else current_version + 1
            if new_version >= current_version:
                self._store[key] = {
                    "value": value,
                    "version": new_version,
                    "timestamp": time.time(),
                }
            return self._store[key]

    def get(self, key):
        with self._lock:
            return self._store.get(key)

    def delete(self, key):
        with self._lock:
            if key in self._store:
                del self._store[key]
                return True
            return False

    def all_keys(self):
        with self._lock:
            return list(self._store.keys())

    def snapshot(self):
        with self._lock:
            return dict(self._store)

    def size(self):
        with self._lock:
            return len(self._store)


def create_app(node_id, port, advertise_url, peers):
    """
    node_id       : e.g. "node_5002"
    port          : local bind port
    advertise_url : the URL other nodes use to reach THIS node
                    e.g. "http://192.168.1.20:5002"
    peers         : {node_id: "http://real-ip:port"} for all OTHER nodes
    """
    app = Flask(node_id)
    store = StorageNode()

    # *** FIX: all_nodes uses real routable URLs, including self ***
    all_nodes = {node_id: advertise_url}
    all_nodes.update(peers)

    election = LeaderElection(node_id, priority=port, all_nodes=all_nodes)
    election.start()

    node_start_time = time.time()

    # ------------------------------------------------------------------ #
    #  Data endpoints                                                       #
    # ------------------------------------------------------------------ #

    @app.route("/kv/<key>", methods=["GET"])
    def local_get(key):
        entry = store.get(key)
        if entry is None:
            return jsonify({"found": False, "key": key, "node": node_id}), 404
        return jsonify({
            "found": True,
            "key": key,
            "value": entry["value"],
            "version": entry["version"],
            "timestamp": entry["timestamp"],
            "node": node_id,
        })

    @app.route("/kv/<key>", methods=["PUT"])
    def local_put(key):
        body = request.get_json(force=True)
        value = body.get("value")
        version = body.get("version")
        entry = store.put(key, value, version)
        logger.info("[%s] PUT key=%s version=%d", node_id, key, entry["version"])
        return jsonify({
            "ok": True,
            "key": key,
            "version": entry["version"],
            "node": node_id,
        })

    @app.route("/kv/<key>", methods=["DELETE"])
    def local_delete(key):
        ok = store.delete(key)
        return jsonify({"ok": ok, "key": key, "node": node_id})

    @app.route("/kv", methods=["GET"])
    def list_keys():
        return jsonify({"node": node_id, "keys": store.all_keys(), "count": store.size()})

    @app.route("/snapshot", methods=["GET"])
    def snapshot():
        return jsonify({"node": node_id, "data": store.snapshot()})

    # ------------------------------------------------------------------ #
    #  Leader election endpoints                                            #
    # ------------------------------------------------------------------ #

    @app.route("/election", methods=["POST"])
    def election_msg():
        body = request.get_json(force=True)
        result = election.handle_election_message(body["from"], body["priority"])
        return jsonify(result)

    @app.route("/leader", methods=["POST"])
    def leader_msg():
        body = request.get_json(force=True)
        election.handle_leader_message(body["leader"])
        return jsonify({"ok": True})

    @app.route("/heartbeat", methods=["POST"])
    def heartbeat():
        body = request.get_json(force=True)
        election.record_heartbeat(body["leader"])
        return jsonify({"ok": True, "node": node_id})

    # ------------------------------------------------------------------ #
    #  Cluster management endpoints                                         #
    # ------------------------------------------------------------------ #

    @app.route("/join", methods=["POST"])
    def join():
        body = request.get_json(force=True)
        new_id = body["node_id"]
        new_url = body["url"]
        peers[new_id] = new_url
        updated = {node_id: advertise_url}
        updated.update(peers)
        election.update_nodes(updated)
        logger.info("[%s] Cluster updated — new peer: %s @ %s", node_id, new_id, new_url)
        return jsonify({"ok": True})

    @app.route("/leave", methods=["POST"])
    def leave():
        body = request.get_json(force=True)
        gone_id = body["node_id"]
        peers.pop(gone_id, None)
        updated = {node_id: advertise_url}
        updated.update(peers)
        election.update_nodes(updated)
        logger.info("[%s] Node %s left the cluster", node_id, gone_id)
        if election.leader == gone_id:
            election.start_election("leader-left")
        return jsonify({"ok": True})

    # ------------------------------------------------------------------ #
    #  Health & info                                                        #
    # ------------------------------------------------------------------ #

    @app.route("/health", methods=["GET"])
    def health():
        return jsonify({
            "status": "ok",
            "node": node_id,
            "port": port,
            "advertise_url": advertise_url,
            "leader": election.leader,
            "is_leader": election.leader == node_id,
            "keys_stored": store.size(),
            "uptime_seconds": round(time.time() - node_start_time, 1),
        })

    @app.route("/info", methods=["GET"])
    def info():
        return jsonify({
            "node": node_id,
            "port": port,
            "advertise_url": advertise_url,
            "peers": list(peers.keys()),
            "leader": election.leader,
        })

    return app


# ------------------------------------------------------------------ #
#  Helpers                                                              #
# ------------------------------------------------------------------ #

def parse_peers(peer_str):
    """Parse 'node_5002=http://192.168.1.20:5002,node_5003=http://...'"""
    peers = {}
    if not peer_str:
        return peers
    for part in peer_str.split(","):
        part = part.strip()
        if "=" in part:
            nid, url = part.split("=", 1)
            peers[nid.strip()] = url.strip()
    return peers


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="KV Store Worker Node")
    parser.add_argument("--node-id", required=True,
                        help="Unique node identifier, e.g. node_5001")
    parser.add_argument("--port", type=int, required=True,
                        help="Port to listen on")
    parser.add_argument("--host", default="0.0.0.0",
                        help="Bind host (default 0.0.0.0 — accepts all interfaces)")
    parser.add_argument("--advertise-url", default=None,
                        help="URL that OTHER nodes use to reach this node. "
                             "e.g. http://192.168.1.10:5001  "
                             "Defaults to http://localhost:PORT for single-machine use.")
    parser.add_argument("--peers", default="",
                        help="Comma-separated peers: node_5002=http://192.168.1.20:5002,...")
    args = parser.parse_args()

    # Resolve advertise URL — MUST be a real IP, not 0.0.0.0
    advertise_url = args.advertise_url or f"http://localhost:{args.port}"

    peers = parse_peers(args.peers)
    logger.info(
        "Starting node %s on port %d | advertise=%s | peers=%s",
        args.node_id, args.port, advertise_url, list(peers.keys()),
    )

    app = create_app(args.node_id, args.port, advertise_url, peers)
    app.run(host=args.host, port=args.port, debug=False, threaded=True)