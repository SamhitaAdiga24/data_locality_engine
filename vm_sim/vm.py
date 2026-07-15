"""
VM simulator: the workload.

A "VM" just owns a vdisk and reads it in a loop. Reads always go to the CURRENT
owner (resolved from the metadata plane each time). At t=10s we migrate the VM
from node1 to node2 and keep reading, logging latency to /out/latency.csv.

Expected shape of the log:
  low latency (local on node1)
  -> migrate -> spike (node2 owns it but reads go remote to node1)
  -> re-replication finishes -> back to low (local on node2)
"""
import csv
import threading
import time

import requests

from common import NODES, get_map

VDISK = "vdisk-A"
COORD = "http://coordinator:8000"
OUT = "/out/latency.csv"
RUN_SECONDS = 30
MIGRATE_AT = 10


def wait_for_cluster():
    for url in NODES.values():
        for _ in range(60):
            try:
                if requests.get(f"{url}/health", timeout=2).ok:
                    break
            except Exception:
                pass
            time.sleep(1)


def read_once():
    owner = get_map(VDISK)["owner"]
    r = requests.get(f"{NODES[owner]}/read/{VDISK}", timeout=10).json()
    return r["latency_ms"], r["local"], owner


def main():
    wait_for_cluster()
    time.sleep(3)

    # initial write: owner node1, replicated to node2
    requests.post(f"{NODES['node1']}/write/{VDISK}",
                  json={"data": "hello-locality",
                        "replicas": ["node1", "node2"]}, timeout=5)
    print("wrote vdisk-A (owner=node1, replicas=[node1,node2]); reading...")

    rows = []
    start = time.time()
    migrated = False

    while time.time() - start < RUN_SECONDS:
        t = round(time.time() - start, 2)
        try:
            lat, local, owner = read_once()
        except Exception as e:
            lat, local, owner = -1, False, f"err:{e}"
        rows.append((t, lat, int(bool(local)), owner))
        print(f"t={t:5.1f}s  owner={owner:6}  local={local}  latency={lat}ms")

        if not migrated and t >= MIGRATE_AT:
            migrated = True
            # fire migration in the background so reads keep flowing during it
            threading.Thread(
                target=lambda: requests.post(
                    f"{COORD}/migrate/{VDISK}/node3", timeout=30),
                daemon=True).start()
            print(">>> migration triggered: node1 -> node2")

        time.sleep(0.3)

    with open(OUT, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["t_sec", "latency_ms", "local", "owner"])
        w.writerows(rows)
    print(f"done -> {OUT}")


if __name__ == "__main__":
    main()
