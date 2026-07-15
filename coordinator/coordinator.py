"""
Coordinator / Curator-lite: the CONTROL plane.

A VM migration is:
  1. Commit the new owner to the metadata plane IMMEDIATELY. The data has not
     moved yet, so `locs` is unchanged -> reads on the new owner go remote
     (this is the latency SPIKE).
  2. Re-replicate: copy the chunk to the new owner (eager, for a clean demo).
  3. Update the map so the new owner now holds a local copy -> fast path
     restored (latency DROPS back down).

We deliberately make step 2 take ~2s so the spike is visible on the graph.
Real Nutanix does this lazily + in the background; the tradeoff is in the notes.
"""
import time

import requests
from fastapi import FastAPI

from common import NODES, get_map, put_map
from coordinator.scheduler import choose_placement

app = FastAPI(title="coordinator")


def gather_stats() -> dict:
    """Poll every node's load signal. This is the scheduler's view of the world."""
    out = {}
    for name, url in NODES.items():
        try:
            out[name] = requests.get(f"{url}/stats", timeout=2).json()
        except Exception:
            out[name] = {"ops_per_sec": 0.0, "vdisks_held": []}
    return out


@app.get("/stats")
def all_stats():
    return gather_stats()


@app.post("/schedule/{vdisk}")
def schedule(vdisk: str, dry_run: bool = False):
    """Run ONE pass of the locality-aware placement policy.

    The coordinator now DECIDES where the vdisk should live, instead of you
    telling it. It weighs load against locality and explains itself.
    """
    meta = get_map(vdisk)
    if not meta:
        return {"error": f"unknown vdisk {vdisk}"}

    stats = gather_stats()
    d = choose_placement(vdisk, meta, stats, list(NODES.keys()))

    result = {"action": d.action, "vdisk": d.vdisk, "from": d.from_node,
              "to": d.to_node, "reason": d.reason, "costs": d.costs,
              "load": {n: s.get("ops_per_sec", 0) for n, s in stats.items()}}

    if d.action == "migrate" and not dry_run:
        migrate(vdisk, d.to_node)
        result["executed"] = True
    return result


@app.post("/migrate/{vdisk}/{new_owner}")
def migrate(vdisk: str, new_owner: str):
    meta = get_map(vdisk)
    old_owner = meta["owner"]

    # 1. COMMIT new placement now. Data hasn't followed yet.
    meta["owner"] = new_owner
    put_map(vdisk, meta)

    # 2. Re-replication (eager). Simulate it taking a moment so the spike shows.
    time.sleep(2.0)
    data = requests.get(f"{NODES[old_owner]}/fetch/{vdisk}", timeout=5).json()["data"]
    requests.post(f"{NODES[new_owner]}/replicate/{vdisk}",
                  json={"data": data}, timeout=5)

    # 3. New owner now physically holds the data -> restore the fast path.
    if new_owner not in meta["locs"]:
        meta["locs"].append(new_owner)
    put_map(vdisk, meta)

    return {"migrated": vdisk, "from": old_owner, "to": new_owner,
            "locs": meta["locs"]}