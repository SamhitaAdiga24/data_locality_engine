"""
Shared helpers used by every service.

The METADATA PLANE (the map of who-holds-what) lives in etcd, which gives us
real Raft consensus for free. We talk to it over its HTTP/JSON gateway so there
are ZERO fragile Python gRPC dependencies (this matters a lot on Windows).

The DATA PLANE (actual chunks) never touches etcd -- nodes ship chunks to each
other directly. Keeping these two planes separate is the whole point of the
project.
"""
import base64
import json
import requests

ETCD = "http://etcd:2379"

# Fixed cluster for the demo. Inside the docker network these resolve by service name.
NODES = {
    "node1": "http://node1:8000",
    "node2": "http://node2:8000",
    "node3": "http://node3:8000",
}


def _b64(s: str) -> str:
    return base64.b64encode(s.encode()).decode()


def _unb64(s: str) -> str:
    return base64.b64decode(s).decode()


def etcd_put(key: str, value: str) -> None:
    requests.post(f"{ETCD}/v3/kv/put",
                  json={"key": _b64(key), "value": _b64(value)}, timeout=5)


def etcd_get(key: str):
    r = requests.post(f"{ETCD}/v3/kv/range",
                      json={"key": _b64(key)}, timeout=5)
    kvs = r.json().get("kvs")
    if not kvs:
        return None
    return _unb64(kvs[0]["value"])


# --- the placement/location map ---------------------------------------------
# meta = {"owner": "node1", "replicas": ["node1","node2"], "locs": ["node1","node2"]}
#   owner : node currently responsible for serving the vdisk (where the VM runs)
#   locs  : nodes that physically hold a copy right now

def get_map(vdisk: str):
    raw = etcd_get(f"/vdisk/{vdisk}")
    return json.loads(raw) if raw else None


def put_map(vdisk: str, meta: dict) -> None:
    etcd_put(f"/vdisk/{vdisk}", json.dumps(meta))
