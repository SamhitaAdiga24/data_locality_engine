"""
Stargate-lite: the per-node DATA-PLANE service.

Responsibilities:
  - store chunks locally on disk
  - on write (as owner): write local, replicate to replica set, commit the map
  - on read: LOCAL fast path if we hold it, else REMOTE slow path (fetch over
    the network from a node that does) -- this remote path is what makes the
    latency spike after a migration.

Data replication here is PRIMARY-BASED (owner -> replicas), NOT consensus.
Only the tiny location map goes through etcd/Raft.
"""
import os
import time
from collections import deque

import requests
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

from common import NODES, get_map, put_map

NODE = os.environ["NODE_ID"]
DATA_DIR = f"/data/{NODE}"
os.makedirs(DATA_DIR, exist_ok=True)

# Load signal for the scheduler: timestamps of recent reads, sliding 5s window.
# ops_per_sec = len(window) / 5. Crude but it's a real measurement, not a guess.
OPS_WINDOW_SEC = 5.0
_recent_ops: deque = deque(maxlen=10000)

# Artificial delays so the graph is legible. Same-host containers talk in <1ms,
# too fast to see; these make "local vs remote" a clear ~25x gap.
LOCAL_DELAY = 0.002   # 2 ms  local read
REMOTE_DELAY = 0.05   # 50 ms network hop

app = FastAPI(title=f"stargate-{NODE}")


class WriteBody(BaseModel):
    data: str
    replicas: list[str] = []


def _path(vdisk: str) -> str:
    return f"{DATA_DIR}/{vdisk}"


def _have_local(vdisk: str) -> bool:
    return os.path.exists(_path(vdisk))


@app.get("/health")
def health():
    return {"node": NODE, "ok": True}


def _ops_per_sec() -> float:
    cutoff = time.time() - OPS_WINDOW_SEC
    while _recent_ops and _recent_ops[0] < cutoff:
        _recent_ops.popleft()
    return round(len(_recent_ops) / OPS_WINDOW_SEC, 2)


@app.get("/stats")
def stats():
    """Load signal consumed by the scheduler. Real measurement from this node."""
    return {"node": NODE,
            "ops_per_sec": _ops_per_sec(),
            "vdisks_held": sorted(os.listdir(DATA_DIR))}


@app.get("/fetch/{vdisk}")
def fetch(vdisk: str):
    """Internal: hand over a raw chunk. No map logic. Used by remote reads and
    by the coordinator during re-replication."""
    if not _have_local(vdisk):
        raise HTTPException(404, f"{NODE} does not hold {vdisk}")
    return {"data": open(_path(vdisk)).read()}


@app.post("/replicate/{vdisk}")
def replicate(vdisk: str, body: WriteBody):
    """Internal: store a copy pushed to us by the owner or coordinator."""
    open(_path(vdisk), "w").write(body.data)
    return {"node": NODE, "stored": True}


@app.post("/write/{vdisk}")
def write(vdisk: str, body: WriteBody):
    """Client write. This node acts as owner."""
    # 1. write locally
    open(_path(vdisk), "w").write(body.data)
    locs = [NODE]
    # 2. primary replication to the replica set (DATA plane, direct node->node)
    for r in body.replicas:
        if r == NODE:
            continue
        try:
            requests.post(f"{NODES[r]}/replicate/{vdisk}",
                          json={"data": body.data}, timeout=5)
            locs.append(r)
        except Exception:
            pass  # a real system would retry / degrade RF; fine for the demo
    # 3. commit the location map to the METADATA plane (etcd)
    put_map(vdisk, {"owner": NODE, "replicas": body.replicas, "locs": locs})
    return {"owner": NODE, "locs": locs}


@app.get("/read/{vdisk}")
def read(vdisk: str):
    """Client read, served by whichever node is the current owner."""
    t0 = time.perf_counter()
    _recent_ops.append(time.time())   # load signal for the scheduler

    if _have_local(vdisk):
        time.sleep(LOCAL_DELAY)
        data = open(_path(vdisk)).read()
        return {"data": data, "local": True, "served_by": NODE,
                "latency_ms": round((time.perf_counter() - t0) * 1000, 2)}

    # SLOW PATH: we're the owner but don't physically hold the data (just
    # migrated here). Consult the map, fetch from a node that has it.
    meta = get_map(vdisk)
    if not meta or not meta["locs"]:
        raise HTTPException(404, "no replica anywhere")
    holder = next((n for n in meta["locs"] if n != NODE), meta["locs"][0])
    time.sleep(REMOTE_DELAY)
    data = requests.get(f"{NODES[holder]}/fetch/{vdisk}", timeout=5).json()["data"]
    return {"data": data, "local": False, "served_by": NODE,
            "fetched_from": holder,
            "latency_ms": round((time.perf_counter() - t0) * 1000, 2)}