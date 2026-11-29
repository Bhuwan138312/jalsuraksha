"""Plot the batch-size sweep on the ThingsBoard tenant next to a loopback baseline.

The loopback baseline (results/local_loopback_sweep.json) is produced by running
benchmark.run_batch_size_sweep against a local MQTT broker with no rate limits
(.env: TB_HOST=127.0.0.1, TB_MQTT_PORT=1883, TB_USE_TLS=false). It isolates the
client-side cost (SQLite reads, JSON encoding, PUBACK wait) from cloud limits.

    python src/plot_sweep_comparison.py      # -> results/fig_sweep_compare.png
"""
import json
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

ROOT = Path(__file__).resolve().parent.parent
cloud = json.loads((ROOT / "results" / "summary.json").read_text())["batch_sweep"]
local = json.loads((ROOT / "results" / "local_loopback_sweep.json").read_text())

plt.rcParams.update({"font.family": "serif", "font.size": 8})
fig, (a1, a2) = plt.subplots(1, 2, figsize=(3.5, 1.9))
for ax, data, title in ((a1, cloud, "ThingsBoard tenant"), (a2, local, "Loopback broker")):
    b = [p["batch_size"] for p in data]
    t = [p["throughput_msg_s"] for p in data]
    e = [p.get("throughput_std", 0.0) for p in data]
    ax.errorbar(b, t, yerr=e, marker="o", ms=3, lw=1, capsize=2, color="#1f4e8c")
    ax.set_xscale("log"); ax.set_title(title, fontsize=8); ax.grid(alpha=0.3)
    ax.set_xlabel("Batch size B")
a1.set_ylabel("Throughput (msg/s)")
a2.set_yscale("log")
fig.tight_layout(pad=0.3)
out = ROOT / "results" / "fig_sweep_compare.png"
fig.savefig(out, dpi=300)
print("saved", out)
