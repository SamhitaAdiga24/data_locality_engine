"""
The money graph. Run this ON YOUR HOST (not in Docker) after the demo finishes:

    pip install matplotlib
    python plot/graph.py

Produces locality_demo.png: latency low -> spike at migration -> recover.
"""
import csv

import matplotlib.pyplot as plt

t, lat, local = [], [], []
with open("out/latency.csv") as f:
    for row in csv.DictReader(f):
        t.append(float(row["t_sec"]))
        lat.append(float(row["latency_ms"]))
        local.append(int(row["local"]))

plt.figure(figsize=(10, 5))
plt.plot(t, lat, lw=1.8, color="#3b3ba0")

# shade every remote read so the "locality lost" window is obvious
for i in range(len(t)):
    if local[i] == 0 and lat[i] > 0:
        plt.axvspan(t[i] - 0.15, t[i] + 0.15, color="red", alpha=0.08)

plt.axvline(10, color="orange", ls="--", label="migration triggered")
plt.xlabel("time (s)")
plt.ylabel("read latency (ms)")
plt.title("Data-locality engine: latency dip & recover through VM migration")
plt.legend()
plt.tight_layout()
plt.savefig("locality_demo.png", dpi=130)
print("saved locality_demo.png")
