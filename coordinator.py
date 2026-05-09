"""
KV Store Coordinator
=====================
The coordinator is the cluster brain:
  • Maintains the consistent hash ring
  • Routes client GET / PUT / DELETE to the right replica nodes
  • Enforces quorum (R + W > N)
  • Detects node failures via health checks
  • Handles dynamic node join / removal
  • Provides cluster topology API for the dashboard

Run:
    python coordinator.py --port 6000 \
        --nodes node_5001=http://localhost:5001,node_5002=http://localhost:5002,...
"""

import argparse
import logging
import threading
import time
import sys, os
from concurrent.futures import ThreadPoolExecutor, as_completed

import requests
from flask import Flask, request, jsonify

sys.path.insert(0, os.path.dirname(__file__))
from consistent_hash import ConsistentHashRing
from quorum import QuorumConfig, resolve_read, STRONG

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
)
logger = logging.getLogger("coordinator")

HEALTH_CHECK_INTERVAL = 4.0   # seconds between probes
NODE_TIMEOUT = 2.0            # per-request timeout to worker nodes
MAX_WORKERS = 20              # thread pool size for parallel requests


class Coordinator:
    def __init__(self, nodes: dict[str, str], quorum: QuorumConfig = STRONG):
        """
        nodes  : {node_id: "http://host:port"}
        quorum : QuorumConfig object
        """
        self.quorum = quorum
        self._ring = ConsistentHashRing()
        self._nodes: dict[str, str] = {}          # node_id -> url (healthy)
        self._dead_nodes: dict[str, str] = {}     # node_id -> url (failed)
        self._lock = threading.RLock()
        self._version_counters: dict[str, int] = {}  # key -> global version
        self._executor = ThreadPoolExecutor(max_workers=MAX_WORKERS)
        self._stats = {
            "reads": 0, "writes": 0, "read_failures": 0,
            "write_failures": 0, "node_failures": 0,
        }

        for node_id, url in nodes.items():
            self._add_node_internal(node_id, url)

        # Start background health monitor
        #threading.Thread(target=self._health_monitor, daemon=True).start()
        logger.info("Coordinator started. Quorum: %s. Nodes: %s", quorum, list(nodes.keys()))

    # ------------------------------------------------------------------ #
    #  Node management                                                      #
    # ------------------------------------------------------------------ #

    def _add_node_internal(self, node_id: str, url: str):
        with self._lock:
            self._nodes[node_id] = url
            self._ring.add_node(node_id)
        logger.info("Node added: %s @ %s", node_id, url)

    def add_node(self, node_id: str, url: str) -> bool:
        with self._lock:
            if node_id in self._nodes:
                return False
            self._dead_nodes.pop(node_id, None)

        self._add_node_internal(node_id, url)
        # Notify all existing nodes about the newcomer
        self._broadcast_join(node_id, url)
        return True

    def remove_node(self, node_id: str):
        with self._lock:
            url = self._nodes.pop(node_id, None) or self._dead_nodes.pop(node_id, None)
            self._ring.remove_node(node_id)
        if url:
            self._broadcast_leave(node_id)
            logger.info("Node removed: %s", node_id)

    def mark_dead(self, node_id: str):
        with self._lock:
            if node_id in self._nodes:
                url = self._nodes.pop(node_id)
                self._dead_nodes[node_id] = url
                self._ring.remove_node(node_id)
                self._stats["node_failures"] += 1
                logger.warning("Node DEAD: %s", node_id)

    def mark_alive(self, node_id: str):
        with self._lock:
            if node_id in self._dead_nodes:
                url = self._dead_nodes.pop(node_id)
                self._nodes[node_id] = url
                self._ring.add_node(node_id)
                logger.info("Node RECOVERED: %s", node_id)

    # ------------------------------------------------------------------ #
    #  Core KV operations                                                   #
    # ------------------------------------------------------------------ #

    def put(self, key: str, value) -> dict:
        with self._lock:
            replicas = self._ring.get_nodes(key, self.quorum.N)
            node_urls = [(nid, self._nodes[nid]) for nid in replicas if nid in self._nodes]

        if len(node_urls) < self.quorum.W:
            self._stats["write_failures"] += 1
            return {
                "ok": False,
                "error": f"Not enough nodes for write quorum "
                         f"(need {self.quorum.W}, have {len(node_urls)})",
                "available": len(node_urls),
                "required": self.quorum.W,
            }

        # Bump global version
        with self._lock:
            version = self._version_counters.get(key, 0) + 1
            self._version_counters[key] = version

        successes = []
        failures = []

        def _write_one(nid, url):
            try:
                r = requests.put(
                    f"{url}/kv/{key}",
                    json={"value": value, "version": version},
                    timeout=NODE_TIMEOUT,
                )
                if r.status_code == 200:
                    return ("ok", nid)
                return ("fail", nid)
            except Exception as e:
                return ("fail", nid)

        futures = {self._executor.submit(_write_one, nid, url): nid
                   for nid, url in node_urls}

        for fut in as_completed(futures):
            status, nid = fut.result()
            if status == "ok":
                successes.append(nid)
            else:
                failures.append(nid)
            if len(successes) >= self.quorum.W:
                break  # quorum met — no need to wait for stragglers

        self._stats["writes"] += 1
        quorum_met = len(successes) >= self.quorum.W

        if not quorum_met:
            self._stats["write_failures"] += 1

        return {
            "ok": quorum_met,
            "key": key,
            "version": version,
            "replicas_targeted": [n for n, _ in node_urls],
            "replicas_written": successes,
            "replicas_failed": failures,
            "quorum_met": quorum_met,
            "W": self.quorum.W,
        }

    def get(self, key: str) -> dict:
        with self._lock:
            replicas = self._ring.get_nodes(key, self.quorum.N)
            node_urls = [(nid, self._nodes[nid]) for nid in replicas if nid in self._nodes]

        if len(node_urls) < self.quorum.R:
            self._stats["read_failures"] += 1
            return {
                "found": False,
                "error": f"Not enough nodes for read quorum "
                         f"(need {self.quorum.R}, have {len(node_urls)})",
            }

        responses = []
        failures = []

        def _read_one(nid, url):
            try:
                r = requests.get(f"{url}/kv/{key}", timeout=NODE_TIMEOUT)
                data = r.json()
                data["node"] = nid
                return data
            except Exception:
                return {"found": False, "node": nid, "error": "unreachable"}

        futures = {self._executor.submit(_read_one, nid, url): nid
                   for nid, url in node_urls}

        for fut in as_completed(futures):
            result = fut.result()
            if result.get("found"):
                responses.append(result)
            else:
                failures.append(result.get("node"))
            if len(responses) >= self.quorum.R:
                break

        self._stats["reads"] += 1

        if len(responses) < self.quorum.R:
            self._stats["read_failures"] += 1
            return {
                "found": False,
                "key": key,
                "error": "Read quorum not met",
                "responses": len(responses),
                "required": self.quorum.R,
            }

        best = resolve_read(responses)
        return {
            "found": True,
            "key": key,
            "value": best["value"],
            "version": best["version"],
            "read_from": best["node"],
            "all_replicas": [r["node"] for r in responses],
            "R": self.quorum.R,
        }

    from concurrent.futures import ThreadPoolExecutor, as_completed

    def delete(self, key: str) -> dict:
        with self._lock:
            replicas = self._ring.get_nodes(key, self.quorum.N)
            node_urls = [(nid, self._nodes[nid]) for nid in replicas if nid in self._nodes]

        success = []
        failed = []

        def delete_node(nid, url):
            try:
                r = requests.delete(f"{url}/kv/{key}", timeout=NODE_TIMEOUT)
                return nid, r.status_code == 200 and r.json().get("ok", False)
            except:
                return nid, False

        with ThreadPoolExecutor(max_workers=len(node_urls)) as executor:
            futures = [executor.submit(delete_node, nid, url) for nid, url in node_urls]

            for future in as_completed(futures):
                nid, ok = future.result()
                if ok:
                    success.append(nid)
                else:
                    failed.append(nid)

                # 🔥 quorum check
                if len(success) >= self.quorum.W:
                    break

        with self._lock:
            self._version_counters.pop(key, None)

        return {
            "ok": len(success) >= self.quorum.W,
            "key": key,
            "deleted_from": success,
            "failed_on": failed,
        }

    # ------------------------------------------------------------------ #
    #  Cluster info                                                          #
    # ------------------------------------------------------------------ #

    def topology(self) -> dict:
        with self._lock:
            return {
                "healthy_nodes": list(self._nodes.keys()),
                "dead_nodes": list(self._dead_nodes.keys()),
                "total_nodes": len(self._nodes) + len(self._dead_nodes),
                "ring_nodes": self._ring.nodes,
                "quorum": {
                    "N": self.quorum.N,
                    "W": self.quorum.W,
                    "R": self.quorum.R,
                },
                "stats": dict(self._stats),
            }

    def node_details(self) -> list[dict]:
        """Fetch health from each node."""
        results = []
        with self._lock:
            all_nodes = {**self._nodes, **self._dead_nodes}

        def _probe(nid, url, alive):
            try:
                r = requests.get(f"{url}/health", timeout=1.5)
                data = r.json()
                data["status"] = "alive"
                data["node_id"] = nid
                return data
            except Exception:
                return {"node_id": nid, "status": "dead", "url": url}

        futs = {self._executor.submit(_probe, nid, url, nid in self._nodes): nid
                for nid, url in all_nodes.items()}
        for fut in as_completed(futs):
            results.append(fut.result())
        return sorted(results, key=lambda x: x["node_id"])

    # ------------------------------------------------------------------ #
    #  Background health monitor                                            #
    # ------------------------------------------------------------------ #

    def _health_monitor(self):
        while True:
            time.sleep(HEALTH_CHECK_INTERVAL)
            with self._lock:
                nodes_snapshot = dict(self._nodes)
                dead_snapshot = dict(self._dead_nodes)

            for nid, url in nodes_snapshot.items():
                try:
                    r = requests.get(f"{url}/health", timeout=1.5)
                    if r.status_code != 200:
                        self.mark_dead(nid)
                except Exception:
                    self.mark_dead(nid)

            for nid, url in dead_snapshot.items():
                try:
                    r = requests.get(f"{url}/health", timeout=1.5)
                    if r.status_code == 200:
                        self.mark_alive(nid)
                except Exception:
                    pass

    # ------------------------------------------------------------------ #
    #  Broadcast helpers                                                    #
    # ------------------------------------------------------------------ #

    def _broadcast_join(self, new_id: str, new_url: str):
        with self._lock:
            targets = list(self._nodes.items())
        for nid, url in targets:
            if nid == new_id:
                continue
            try:
                requests.post(f"{url}/join",
                              json={"node_id": new_id, "url": new_url},
                              timeout=1.0)
            except Exception:
                pass

    def _broadcast_leave(self, gone_id: str):
        with self._lock:
            targets = list(self._nodes.items())
        for nid, url in targets:
            try:
                requests.post(f"{url}/leave",
                              json={"node_id": gone_id},
                              timeout=1.0)
            except Exception:
                pass


# ------------------------------------------------------------------ #
#  Flask App                                                            #
# ------------------------------------------------------------------ #

def create_coordinator_app(coord: Coordinator) -> Flask:
    app = Flask("coordinator")

    @app.route("/kv/<key>", methods=["GET"])
    def kv_get(key):
        result = coord.get(key)
        status = 200 if result.get("found") else 404
        return jsonify(result), status

    @app.route("/kv/<key>", methods=["PUT"])
    def kv_put(key):
        body = request.get_json(force=True)
        result = coord.put(key, body.get("value"))
        status = 200 if result.get("ok") else 503
        return jsonify(result), status

    @app.route("/kv/<key>", methods=["DELETE"])
    def kv_delete(key):
        return jsonify(coord.delete(key))

    @app.route("/topology", methods=["GET"])
    def topology():
        return jsonify(coord.topology())

    @app.route("/nodes", methods=["GET"])
    def nodes():
        return jsonify({"nodes": coord.node_details()})

    @app.route("/nodes/<node_id>", methods=["POST"])
    def add_node(node_id):
        body = request.get_json(force=True)
        ok = coord.add_node(node_id, body["url"])
        return jsonify({"ok": ok, "node_id": node_id})

    @app.route("/nodes/<node_id>", methods=["DELETE"])
    def remove_node(node_id):
        coord.remove_node(node_id)
        return jsonify({"ok": True, "node_id": node_id})

    @app.route("/health", methods=["GET"])
    def health():
        topo = coord.topology()
        return jsonify({
            "status": "ok",
            "healthy_nodes": len(topo["healthy_nodes"]),
            "dead_nodes": len(topo["dead_nodes"]),
        })

    return app


# ------------------------------------------------------------------ #
#  Entry point                                                          #
# ------------------------------------------------------------------ #

def parse_nodes(nodes_str: str) -> dict[str, str]:
    result = {}
    for part in nodes_str.split(","):
        part = part.strip()
        if "=" in part:
            nid, url = part.split("=", 1)
            result[nid.strip()] = url.strip()
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="KV Store Coordinator")
    parser.add_argument("--port", type=int, default=6000)
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument(
        "--nodes", required=True,
        help="node_5001=http://localhost:5001,node_5002=http://localhost:5002,..."
    )
    parser.add_argument("--replication", type=int, default=3, help="N (replication factor)")
    parser.add_argument("--write-quorum", type=int, default=2, help="W")
    parser.add_argument("--read-quorum", type=int, default=2, help="R")
    args = parser.parse_args()

    nodes = parse_nodes(args.nodes)
    quorum = QuorumConfig(N=args.replication, W=args.write_quorum, R=args.read_quorum)

    coord = Coordinator(nodes, quorum)
    app = create_coordinator_app(coord)
    logger.info("Coordinator on port %d | %s", args.port, quorum)
    app.run(host=args.host, port=args.port, debug=False, threaded=True)