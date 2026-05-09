"""
KV Store Client
================
A Python client that talks to the Coordinator's REST API.

Usage as library:
    from client.kv_client import KVClient
    c = KVClient("http://localhost:6000")
    c.put("name", "Alice")
    print(c.get("name"))

Usage as CLI:
    python -m client.kv_client --host http://localhost:6000 put name Alice
    python -m client.kv_client --host http://localhost:6000 get name
    python -m client.kv_client --host http://localhost:6000 delete name
    python -m client.kv_client --host http://localhost:6000 topology
    python -m client.kv_client --host http://localhost:6000 nodes
"""

import argparse
import json
import logging
import sys
import os
import requests
from typing import Any

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))

logger = logging.getLogger("kv_client")


class KVClient:
    """Client for the distributed KV store coordinator."""

    def __init__(self, coordinator_url: str, timeout: float = 5.0):
        self.url = coordinator_url.rstrip("/")
        self.timeout = timeout

    # ------------------------------------------------------------------ #
    #  Core operations                                                      #
    # ------------------------------------------------------------------ #

    def put(self, key: str, value: Any) -> dict:
        """Write a key-value pair. Blocks until quorum is met."""
        r = requests.put(
            f"{self.url}/kv/{key}",
            json={"value": value},
            timeout=self.timeout,
        )
        return r.json()

    def get(self, key: str) -> Any:
        """Read a key. Returns the value or raises KeyError."""
        r = requests.get(f"{self.url}/kv/{key}", timeout=self.timeout)
        data = r.json()
        if not data.get("found"):
            raise KeyError(f"Key not found: {key}")
        return data["value"]

    def get_full(self, key: str) -> dict:
        """Read a key and return the full response (value, version, metadata)."""
        r = requests.get(f"{self.url}/kv/{key}", timeout=self.timeout)
        return r.json()

    def delete(self, key: str) -> dict:
        r = requests.delete(f"{self.url}/kv/{key}", timeout=self.timeout)
        return r.json()

    # ------------------------------------------------------------------ #
    #  Cluster info                                                         #
    # ------------------------------------------------------------------ #

    def topology(self) -> dict:
        r = requests.get(f"{self.url}/topology", timeout=self.timeout)
        return r.json()

    def nodes(self) -> list[dict]:
        r = requests.get(f"{self.url}/nodes", timeout=self.timeout)
        return r.json().get("nodes", [])

    def health(self) -> dict:
        r = requests.get(f"{self.url}/health", timeout=self.timeout)
        return r.json()

    def add_node(self, node_id: str, url: str) -> dict:
        r = requests.post(
            f"{self.url}/nodes/{node_id}",
            json={"url": url},
            timeout=self.timeout,
        )
        return r.json()

    def remove_node(self, node_id: str) -> dict:
        r = requests.delete(f"{self.url}/nodes/{node_id}", timeout=self.timeout)
        return r.json()

    # ------------------------------------------------------------------ #
    #  Convenience                                                          #
    # ------------------------------------------------------------------ #

    def put_many(self, pairs: dict) -> list[dict]:
        return [self.put(k, v) for k, v in pairs.items()]

    def __repr__(self):
        return f"KVClient({self.url})"


# ------------------------------------------------------------------ #
#  Pretty printing                                                      #
# ------------------------------------------------------------------ #

def _pprint(data):
    print(json.dumps(data, indent=2, default=str))


# ------------------------------------------------------------------ #
#  CLI                                                                  #
# ------------------------------------------------------------------ #

def main():
    parser = argparse.ArgumentParser(description="Distributed KV Store CLI")
    parser.add_argument("--host", default="http://localhost:6000",
                        help="Coordinator URL (default: http://localhost:6000)")
    sub = parser.add_subparsers(dest="cmd", required=True)

    # put
    p = sub.add_parser("put", help="Write a key-value pair")
    p.add_argument("key")
    p.add_argument("value")

    # get
    p = sub.add_parser("get", help="Read a value")
    p.add_argument("key")
    p.add_argument("--full", action="store_true", help="Show full metadata")

    # delete
    p = sub.add_parser("delete", help="Delete a key")
    p.add_argument("key")

    # topology
    sub.add_parser("topology", help="Show cluster topology and stats")

    # nodes
    sub.add_parser("nodes", help="Show per-node health details")

    # add-node
    p = sub.add_parser("add-node", help="Add a node to the cluster")
    p.add_argument("node_id")
    p.add_argument("url")

    # remove-node
    p = sub.add_parser("remove-node", help="Remove a node from the cluster")
    p.add_argument("node_id")

    args = parser.parse_args()
    client = KVClient(args.host)

    try:
        if args.cmd == "put":
            # Try to parse value as JSON (for numbers, lists, dicts)
            try:
                value = json.loads(args.value)
            except Exception:
                value = args.value
            result = client.put(args.key, value)
            ok = result.get("ok")
            print(f"{'✅' if ok else '❌'} PUT {args.key} -> {args.value}")
            _pprint(result)

        elif args.cmd == "get":
            if args.full:
                _pprint(client.get_full(args.key))
            else:
                try:
                    val = client.get(args.key)
                    print(f"✅ {args.key} = {val}")
                except KeyError as e:
                    print(f"❌ {e}")

        elif args.cmd == "delete":
            _pprint(client.delete(args.key))

        elif args.cmd == "topology":
            _pprint(client.topology())

        elif args.cmd == "nodes":
            nodes = client.nodes()
            print(f"{'NODE':<20} {'STATUS':<8} {'LEADER':<8} {'KEYS':<6} UPTIME")
            print("─" * 60)
            for n in nodes:
                leader_mark = "★" if n.get("is_leader") else " "
                status = n.get("status", "?")
                status_icon = "🟢" if status == "alive" else "🔴"
                print(f"{n['node_id']:<20} {status_icon} {status:<6} "
                      f"{leader_mark:<8} {n.get('keys_stored', '?'):<6} "
                      f"{n.get('uptime_seconds', '?')}s")

        elif args.cmd == "add-node":
            _pprint(client.add_node(args.node_id, args.url))

        elif args.cmd == "remove-node":
            _pprint(client.remove_node(args.node_id))

    except requests.exceptions.ConnectionError:
        print(f"❌ Cannot connect to coordinator at {args.host}")
        sys.exit(1)
    except Exception as e:
        print(f"❌ Error: {e}")
        sys.exit(1)


if __name__ == "__main__":
    logging.basicConfig(level=logging.WARNING)
    main()