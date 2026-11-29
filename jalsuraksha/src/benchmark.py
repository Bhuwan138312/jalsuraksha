"""Step 6 Quantitative Benchmark & Figure Generator for JalSuraksha.

Measures all six mandatory metrics required by ITS67404 Assessment Task 3:
1. End-to-end latency (mean, median, P95, max over >= 200 messages)
2. Message delivery ratio (%, over a run including an outage)
3. Alarm activation delay (mean over >= 10 alarm events; uses ThingsBoard REST API
   when TB_USERNAME/TB_PASSWORD are provided in .env)
4. Buffer flush throughput (messages/sec across empirical batch sizes)
5. Recovery time (seconds from reconnect to empty buffer for stated buffer depth)
6. Data loss (count and percentage after full sync)

Outputs:
- results/benchmark_summary.json
- results/fig_outage_backfill.png
- results/fig_batch_throughput.png
- results/fig_latency_distribution.png
"""

from __future__ import annotations

import argparse
from dataclasses import asdict, dataclass
import json
import logging
import os
from pathlib import Path
import statistics
import sys
sys.dont_write_bytecode = True
import tempfile
import time
from typing import Any, Dict, List, Optional, Tuple
import urllib.error
import urllib.parse
import urllib.request

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

from config import NodeConfig, Settings, load_settings
from database import StoreAndForwardBuffer
from mqtt import ThingsBoardMQTTTransport
from sensors import VirtualEdgeNodeSimulator


logger = logging.getLogger("jalsuraksha.benchmark")
RESULTS_DIR = Path(__file__).resolve().parent.parent / "results"


@dataclass
class LatencyStats:
    sample_count: int
    mean_ms: float
    median_ms: float
    p95_ms: float
    max_ms: float


@dataclass
class BatchSweepPoint:
    batch_size: int
    buffer_depth: int
    recovery_time_s: float          # mean over successful repetitions
    throughput_msg_s: float         # mean over successful repetitions
    throughput_std: float = 0.0
    recovery_std: float = 0.0
    runs_ok: int = 0
    runs_total: int = 0


class ThingsBoardRestClient:
    """Minimal stdlib HTTP client for verifying server-side telemetry & alarms."""

    def __init__(self, base_url: str, username: str, password: str) -> None:
        self.base_url = base_url.rstrip("/")
        self.username = username
        self.password = password
        self._jwt: Optional[str] = None

    def _request(self, method: str, path: str, body: Optional[Dict[str, Any]] = None) -> Any:
        url = f"{self.base_url}{path}"
        headers = {"Content-Type": "application/json", "Accept": "application/json"}
        if self._jwt:
            headers["X-Authorization"] = f"Bearer {self._jwt}"
        data = json.dumps(body).encode("utf-8") if body is not None else None
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        with urllib.request.urlopen(req, timeout=15) as resp:
            raw = resp.read().decode("utf-8")
            return json.loads(raw) if raw else None

    def login(self) -> None:
        res = self._request("POST", "/api/auth/login", {"username": self.username, "password": self.password})
        self._jwt = res["token"]

    def get_device_id(self, device_name: str) -> str:
        q = urllib.parse.quote(device_name)
        res = self._request("GET", f"/api/tenant/devices?deviceName={q}")
        return str(res["id"]["id"])

    def get_timeseries(self, device_id: str, keys: str, start_ms: int, end_ms: int, limit: int = 1000) -> Dict[str, List[Dict[str, Any]]]:
        q_keys = urllib.parse.quote(keys)
        return self._request(
            "GET",
            f"/api/plugins/telemetry/DEVICE/{device_id}/values/timeseries?keys={q_keys}&startTs={start_ms}&endTs={end_ms}&limit={limit}&agg=NONE",
        ) or {}

    def get_alarms(self, device_id: str, start_ms: int, end_ms: int, page_size: int = 100) -> List[Dict[str, Any]]:
        res = self._request(
            "GET",
            f"/api/alarm/DEVICE/{device_id}?startTime={start_ms}&endTime={end_ms}&pageSize={page_size}&page=0&sortProperty=createdTime&sortOrder=ASC",
        )
        return list((res or {}).get("data", []))


def compute_latency_stats(latencies_ms: List[float]) -> LatencyStats:
    arr = np.array(latencies_ms, dtype=float)
    return LatencyStats(
        sample_count=len(latencies_ms),
        mean_ms=round(float(np.mean(arr)), 2),
        median_ms=round(float(np.median(arr)), 2),
        p95_ms=round(float(np.percentile(arr, 95)), 2),
        max_ms=round(float(np.max(arr)), 2),
    )


def run_latency_and_outage_experiment(
    settings: Settings,
    node: NodeConfig,
    live_count: int = 210,
    outage_count: int = 60,
    batch_size: int = 5,
) -> Dict[str, Any]:
    """Measure latency over >=200 live messages plus an outage-and-backfill run."""
    with tempfile.TemporaryDirectory() as tmpdir:
        buf = StoreAndForwardBuffer(Path(tmpdir) / "bench_main.db", max_rows_per_node=5000)
        sim = VirtualEdgeNodeSimulator(node, seed=2026, start_wall_ms=int(time.time() * 1000))
        transport = ThingsBoardMQTTTransport(
            node_id=node.node_id,
            node_name=node.name,
            host=settings.tb_host,
            port=settings.tb_mqtt_port,
            access_token=node.access_token,
            use_tls=settings.tb_use_tls,
            ca_certs=settings.tb_ca_certs,
        )
        try:
            if not transport.ensure_connected(wait_timeout_s=10.0):
                raise RuntimeError("Failed to connect to ThingsBoard MQTT/TLS for latency benchmark")

            latencies_ms: List[float] = []
            trace_rows: List[Dict[str, Any]] = []
            generated_ts: List[int] = []
            run_start_ms = int(time.time() * 1000) - 1000

            # Phase 1: Live streaming (>= 200 messages)
            logger.info("Phase 1: Publishing %d live QoS 1 messages...", live_count)
            for i in range(live_count):
                if i == 30:
                    sim.trigger_intrusion(peak_turbidity_delta=420.0, tau_rise_s=60.0, tau_decay_s=600.0)
                t_gen_ms = int(time.time() * 1000)
                sample = sim.step(dt_s=10.0, ts_ms=t_gen_ms, rssi_dbm=-73, buffer_depth=0)
                buf.enqueue(sample)
                generated_ts.append(t_gen_ms)

                flushed = transport.flush_buffer(buf, batch_size=1)
                t_ack_ms = int(time.time() * 1000)
                if flushed == 1:
                    latencies_ms.append(float(t_ack_ms - t_gen_ms))
                trace_rows.append({
                    "tick": i,
                    "phase": "live",
                    "turbidity_ntu": sample.values["turbidity_ntu"],
                    "ph": sample.values["ph"],
                    "tds_ppm": sample.values["tds_ppm"],
                    "buffer_depth": buf.get_pending_count(node.node_id),
                })
                time.sleep(0.25)  # Respect ThingsBoard Cloud per-device MQTT rate ceiling

            # Phase 2: Simulated outage accumulation
            logger.info("Phase 2: Simulating cellular outage for %d readings...", outage_count)
            transport.set_simulated_outage(True)
            for j in range(outage_count):
                t_gen_ms = int(time.time() * 1000)
                pending = buf.get_pending_count(node.node_id)
                sample = sim.step(dt_s=10.0, ts_ms=t_gen_ms, rssi_dbm=-120, buffer_depth=pending + 1)
                buf.enqueue(sample)
                generated_ts.append(t_gen_ms)
                trace_rows.append({
                    "tick": live_count + j,
                    "phase": "outage",
                    "turbidity_ntu": sample.values["turbidity_ntu"],
                    "ph": sample.values["ph"],
                    "tds_ppm": sample.values["tds_ppm"],
                    "buffer_depth": buf.get_pending_count(node.node_id),
                })
                time.sleep(0.05)

            # Phase 3: Reconnect and measure recovery time & throughput (retry after backoff until empty)
            logger.info("Phase 3: Restoring link and flushing %d buffered rows (batch_size=%d)...", outage_count, batch_size)
            transport.set_simulated_outage(False)
            t_reconnect_start = time.perf_counter()
            flushed_outage = 0
            deadline = time.monotonic() + 90.0
            while buf.get_pending_count(node.node_id) > 0 and time.monotonic() < deadline:
                if not transport.ensure_connected(wait_timeout_s=10.0):
                    time.sleep(0.5)
                    continue
                flushed_outage += transport.flush_buffer(buf, batch_size=batch_size)
            if buf.get_pending_count(node.node_id) > 0 and not transport.is_connected():
                logger.warning("Phase 3 ended with %d rows still pending after 90s timeout", buf.get_pending_count(node.node_id))
            recovery_s = time.perf_counter() - t_reconnect_start

            run_end_ms = int(time.time() * 1000) + 5000
            stats = buf.get_stats(node.node_id)
            total_generated = live_count + outage_count
            delivery_ratio_pct = round(100.0 * stats.total_synced / total_generated, 2)

            return {
                "node_name": node.name,
                "run_start_ms": run_start_ms,
                "run_end_ms": run_end_ms,
                "total_generated": total_generated,
                "total_synced": stats.total_synced,
                "pending_remaining": stats.pending_count,
                "evicted": stats.total_evicted,
                "delivery_ratio_pct": delivery_ratio_pct,
                "latency_ms": asdict(compute_latency_stats(latencies_ms)),
                "latencies_raw_ms": latencies_ms,
                "outage_buffer_depth": outage_count,
                "outage_flushed": flushed_outage,
                "recovery_time_s": round(recovery_s, 3),
                "flush_throughput_msg_s": round(flushed_outage / recovery_s, 2) if recovery_s > 0 else 0.0,
                "generated_ts_sample": generated_ts,
                "live_ts": generated_ts[:live_count],
                "trace_rows": trace_rows,
            }
        finally:
            transport.close()
            buf.close()


def run_batch_size_sweep(
    settings: Settings,
    node: NodeConfig,
    batch_sizes: List[int],
    buffer_depth: int = 100,
    repeats: int = 3,
) -> List[BatchSweepPoint]:
    """Empirically measure flush throughput & recovery time across batch sizes.

    Each batch size is repeated ``repeats`` times on a fresh buffer of
    ``buffer_depth`` rows; mean and standard deviation are reported so a single
    noisy run (cloud rate limiting, Wi-Fi jitter) cannot decide the optimum.
    A run that does not drain the whole buffer counts as failed.
    """
    points: List[BatchSweepPoint] = []
    for bsz in batch_sizes:
        tputs: List[float] = []
        recs: List[float] = []
        for rep in range(repeats):
            with tempfile.TemporaryDirectory() as tmpdir:
                buf = StoreAndForwardBuffer(Path(tmpdir) / f"sweep_{bsz}_{rep}.db", max_rows_per_node=5000)
                sim = VirtualEdgeNodeSimulator(node, seed=99 + rep)
                transport = ThingsBoardMQTTTransport(
                    node_id=node.node_id,
                    node_name=node.name,
                    host=settings.tb_host,
                    port=settings.tb_mqtt_port,
                    access_token=node.access_token,
                    use_tls=settings.tb_use_tls,
                    ca_certs=settings.tb_ca_certs,
                )
                try:
                    base_ms = int(time.time() * 1000) - buffer_depth * 2000
                    for k in range(buffer_depth):
                        sample = sim.step(dt_s=2.0, ts_ms=base_ms + k * 2000, rssi_dbm=-120, buffer_depth=k + 1)
                        buf.enqueue(sample)
                    if not transport.ensure_connected(wait_timeout_s=10.0):
                        logger.warning("Batch sweep B=%d rep %d: connect failed", bsz, rep + 1)
                        continue
                    t0 = time.perf_counter()
                    flushed = transport.flush_buffer(buf, batch_size=bsz)
                    elapsed = time.perf_counter() - t0
                    ok = flushed == buffer_depth
                    logger.info(
                        "Batch sweep B=%3d rep %d/%d | flushed=%d/%d | recovery=%.3fs | throughput=%.2f msg/s%s",
                        bsz, rep + 1, repeats, flushed, buffer_depth, elapsed,
                        flushed / elapsed if elapsed > 0 else 0.0, "" if ok else "  (INCOMPLETE - counted as failed)",
                    )
                    if ok and elapsed > 0:
                        tputs.append(flushed / elapsed)
                        recs.append(elapsed)
                finally:
                    transport.close()
                    buf.close()
            time.sleep(10.0)  # let ThingsBoard rate-limit windows reset between runs
        points.append(BatchSweepPoint(
            batch_size=bsz,
            buffer_depth=buffer_depth,
            recovery_time_s=round(statistics.mean(recs), 3) if recs else 0.0,
            throughput_msg_s=round(statistics.mean(tputs), 2) if tputs else 0.0,
            throughput_std=round(statistics.stdev(tputs), 2) if len(tputs) > 1 else 0.0,
            recovery_std=round(statistics.stdev(recs), 3) if len(recs) > 1 else 0.0,
            runs_ok=len(tputs),
            runs_total=repeats,
        ))
    return points


def run_alarm_delay_experiment(
    settings: Settings,
    node: NodeConfig,
    rest: ThingsBoardRestClient,
    events_target: int = 10,
) -> Dict[str, Any]:
    """Trigger >= 10 distinct threshold breach/clear cycles and measure alarm creation delay."""
    device_id = rest.get_device_id(node.name)
    sim = VirtualEdgeNodeSimulator(node, seed=77)
    transport = ThingsBoardMQTTTransport(
        node_id=node.node_id,
        node_name=node.name,
        host=settings.tb_host,
        port=settings.tb_mqtt_port,
        access_token=node.access_token,
        use_tls=settings.tb_use_tls,
        ca_certs=settings.tb_ca_certs,
    )
    delays_ms: List[float] = []
    try:
        if not transport.ensure_connected(wait_timeout_s=10.0):
            raise RuntimeError("MQTT connect failed for alarm delay experiment")

        with tempfile.TemporaryDirectory() as tmpdir:
            buf = StoreAndForwardBuffer(Path(tmpdir) / "alarm_bench.db")
            try:
                for idx in range(events_target):
                    # Send a clean baseline reading (<40 NTU) so previous High Turbidity clears
                    clean_ts = int(time.time() * 1000)
                    clean_sample = sim.step(dt_s=5.0, ts_ms=clean_ts)
                    clean_sample.values["turbidity_ntu"] = 4.0
                    clean_sample.values["ph"] = 7.20
                    clean_sample.values["tds_ppm"] = 170.0
                    buf.enqueue(clean_sample)
                    transport.flush_buffer(buf, batch_size=1)
                    time.sleep(1.2)

                    # Send a threshold-breaching reading (High Turbidity > 50 NTU)
                    breach_ts = int(time.time() * 1000)
                    breach_sample = sim.step(dt_s=5.0, ts_ms=breach_ts)
                    breach_sample.values["turbidity_ntu"] = 120.0
                    breach_sample.values["ph"] = 7.10
                    breach_sample.values["tds_ppm"] = 240.0
                    buf.enqueue(breach_sample)
                    transport.flush_buffer(buf, batch_size=1)

                    # Poll ThingsBoard REST alarms for the newly created High Turbidity alarm
                    created_ms: Optional[int] = None
                    deadline = time.monotonic() + 10.0
                    while time.monotonic() < deadline:
                        alarms = rest.get_alarms(device_id, start_ms=breach_ts - 2000, end_ms=breach_ts + 20000)
                        matching = [a for a in alarms if a.get("type") == "High Turbidity" and int(a["createdTime"]) >= breach_ts - 500]
                        if matching:
                            created_ms = int(matching[-1]["createdTime"])
                            break
                        time.sleep(0.3)

                    if created_ms is not None:
                        delay = max(0.0, float(created_ms - breach_ts))
                        delays_ms.append(delay)
                        logger.info("Alarm event %2d/%d: activation delay = %.0f ms", idx + 1, events_target, delay)
                    else:
                        logger.warning("Alarm event %2d/%d not observed within 10s", idx + 1, events_target)

                # Clear final alarm
                clear_sample = sim.step(dt_s=5.0, ts_ms=int(time.time() * 1000))
                clear_sample.values["turbidity_ntu"] = 3.5
                buf.enqueue(clear_sample)
                transport.flush_buffer(buf, batch_size=1)
            finally:
                buf.close()
    finally:
        transport.close()

    return {
        "events_measured": len(delays_ms),
        "delays_ms": delays_ms,
        "mean_alarm_delay_ms": round(statistics.mean(delays_ms), 2) if delays_ms else None,
        "median_alarm_delay_ms": round(statistics.median(delays_ms), 2) if delays_ms else None,
    }


def generate_figures(summary: Dict[str, Any], out_dir: Path) -> List[Path]:
    """Render publication-quality matplotlib figures for the IEEE manuscript."""
    out_dir.mkdir(parents=True, exist_ok=True)
    plt.rcParams.update({"font.size": 10, "axes.grid": True, "grid.alpha": 0.3})
    paths: List[Path] = []

    # Figure 1: Outage & Backfill + Buffer Depth
    trace = summary["main_run"]["trace_rows"]
    ticks = [r["tick"] for r in trace]
    turb = [r["turbidity_ntu"] for r in trace]
    ph = [r["ph"] for r in trace]
    buf_depth = [r["buffer_depth"] for r in trace]
    outage_ticks = [r["tick"] for r in trace if r["phase"] == "outage"]

    fig, (ax1, ax2) = plt.subplots(2, 1, figsize=(7.2, 5.0), sharex=True, gridspec_kw={"height_ratios": [2, 1]})
    if outage_ticks:
        ax1.axvspan(outage_ticks[0], outage_ticks[-1], color="#fecaca", alpha=0.45, label="Simulated Cellular Outage")
        ax2.axvspan(outage_ticks[0], outage_ticks[-1], color="#fecaca", alpha=0.45)

    l1, = ax1.plot(ticks, turb, color="#1d4ed8", linewidth=1.8, label="Turbidity (NTU)")
    ax1.set_ylabel("Turbidity (NTU)", color="#1d4ed8")
    ax1b = ax1.twinx()
    l2, = ax1b.plot(ticks, ph, color="#059669", linewidth=1.6, linestyle="--", label="pH")
    ax1b.set_ylabel("pH", color="#059669")
    ax1b.grid(False)
    ax1.set_title("Coupled Contamination Event & SQLite Store-and-Forward Outage Trace")
    ax1.legend(handles=[l1, l2], loc="upper right", fontsize=8.5)

    ax2.fill_between(ticks, buf_depth, color="#d97706", alpha=0.35)
    ax2.plot(ticks, buf_depth, color="#b45309", linewidth=1.6, label="SQLite Pending Rows")
    ax2.set_ylabel("Buffer Depth")
    ax2.set_xlabel("Sample Index")
    ax2.legend(loc="upper left", fontsize=8.5)
    fig.tight_layout()
    p1 = out_dir / "outage.png"
    fig.savefig(p1, dpi=300)
    plt.close(fig)
    paths.append(p1)

    # Figure 2: Empirical Batch Size vs Throughput & Recovery Time
    sweep = summary["batch_sweep"]
    if sweep:
        bsizes = [str(p["batch_size"]) for p in sweep]
        tputs = [p["throughput_msg_s"] for p in sweep]
        recs = [p["recovery_time_s"] for p in sweep]

        fig, ax1 = plt.subplots(figsize=(6.8, 3.8))
        x = np.arange(len(bsizes))
        t_err = [p.get("throughput_std", 0.0) for p in sweep]
        bars = ax1.bar(x, tputs, width=0.55, yerr=t_err, capsize=3, color="#2563eb", alpha=0.85,
                       label="Flush Throughput (msg/s)")
        ax1.set_xticks(x)
        ax1.set_xticklabels(bsizes)
        ax1.set_xlabel("MQTT Replay Batch Size (records/message)")
        ax1.set_ylabel("Flush Throughput (msg/s)", color="#1d4ed8")
        ax2 = ax1.twinx()
        ax2.plot(x, recs, color="#dc2626", marker="o", linewidth=2.0, label="Recovery Time (s)")
        ax2.set_ylabel("Recovery Time (s)", color="#dc2626")
        ax2.grid(False)
        ax1.set_title(f"Batch Size vs Flush Throughput ({sweep[0]['buffer_depth']} rows, mean of "
                      f"{sweep[0].get('runs_total', 1)} runs, error bars = 1 SD)")
        for bar, val in zip(bars, tputs):
            ax1.text(bar.get_x() + bar.get_width() / 2, val, f"{val:.1f}", ha="center", va="bottom", fontsize=8)
        fig.tight_layout()
        p2 = out_dir / "throughput.png"
        fig.savefig(p2, dpi=300)
        plt.close(fig)
        paths.append(p2)

    # Figure 3: End-to-End MQTT/TLS Latency Distribution
    sv = summary.get("server_verification", {})
    use_e2e = bool(sv.get("e2e_raw_ms"))
    lat = sv["e2e_raw_ms"] if use_e2e else summary["main_run"]["latencies_raw_ms"]
    if lat:
        fig, ax = plt.subplots(figsize=(6.8, 3.6))
        ax.hist(lat, bins=20, color="#0d9488", edgecolor="white", alpha=0.88)
        ls = sv["e2e_latency_ms"] if use_e2e else summary["main_run"]["latency_ms"]
        ax.axvline(ls["mean_ms"], color="#1d4ed8", linestyle="-", linewidth=1.8, label=f"Mean = {ls['mean_ms']} ms")
        ax.axvline(ls["median_ms"], color="#7c3aed", linestyle="--", linewidth=1.8, label=f"Median = {ls['median_ms']} ms")
        ax.axvline(ls["p95_ms"], color="#dc2626", linestyle=":", linewidth=2.0, label=f"P95 = {ls['p95_ms']} ms")
        ax.set_xlabel("Generation-to-ThingsBoard-receipt latency (ms)" if use_e2e
                      else "Publish-to-PUBACK Latency over MQTT/TLS 8883 (ms)")
        ax.set_ylabel("Message Count")
        ax.set_title(f"{'End-to-end' if use_e2e else 'QoS 1 PUBACK'} latency distribution (n = {ls['sample_count']})")
        ax.legend(fontsize=8.5)
        fig.tight_layout()
        p3 = out_dir / "latency.png"
        fig.savefig(p3, dpi=300)
        plt.close(fig)
        paths.append(p3)

    return paths


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)-7s | %(message)s", datefmt="%H:%M:%S")
    parser = argparse.ArgumentParser(description="JalSuraksha Quantitative Benchmark")
    parser.add_argument("--live-count", type=int, default=210, help="Live messages (>=200 required)")
    parser.add_argument("--outage-count", type=int, default=60, help="Outage buffered messages")
    parser.add_argument("--sweep-depth", type=int, default=100, help="Buffer depth for batch size sweep")
    parser.add_argument("--sweep-repeats", type=int, default=3, help="Repetitions per batch size")
    parser.add_argument("--alarm-events", type=int, default=12, help="Alarm events to measure (>=10 required)")
    parser.add_argument("--trigger-alarms", type=int, default=0, help="Trigger N breach/clear cycles on node-2 and log breach timestamps")
    args = parser.parse_args()

    settings = load_settings()
    if args.trigger_alarms > 0:
        node2 = settings.nodes[1]
        if not node2.has_valid_token():
            raise RuntimeError(f"Missing valid token for {node2.token_env_var} in .env")
        sim = VirtualEdgeNodeSimulator(node2, seed=77)
        transport = ThingsBoardMQTTTransport(
            node_id=node2.node_id,
            node_name=node2.name,
            host=settings.tb_host,
            port=settings.tb_mqtt_port,
            access_token=node2.access_token,
            use_tls=settings.tb_use_tls,
            ca_certs=settings.tb_ca_certs,
        )
        events: List[Dict[str, Any]] = []
        with tempfile.TemporaryDirectory() as tmpdir:
            buf = StoreAndForwardBuffer(Path(tmpdir) / "alarm_trigger.db")
            try:
                if not transport.ensure_connected(wait_timeout_s=10.0):
                    raise RuntimeError("MQTT connect failed for --trigger-alarms")
                for idx in range(args.trigger_alarms):
                    clean_s = sim.step(dt_s=5.0, ts_ms=int(time.time() * 1000))
                    clean_s.values["turbidity_ntu"] = 3.5
                    buf.enqueue(clean_s)
                    transport.flush_buffer(buf, batch_size=1)
                    time.sleep(1.5)

                    breach_ms = int(time.time() * 1000)
                    breach_s = sim.step(dt_s=5.0, ts_ms=breach_ms)
                    breach_s.values["turbidity_ntu"] = 125.0
                    buf.enqueue(breach_s)
                    transport.flush_buffer(buf, batch_size=1)
                    events.append({"event": idx + 1, "breach_ts_ms": breach_ms})
                    logger.info("Triggered High Turbidity %d/%d at ts=%d", idx + 1, args.trigger_alarms, breach_ms)
                    time.sleep(1.5)

                # Clear final alarm
                clear_s = sim.step(dt_s=5.0, ts_ms=int(time.time() * 1000))
                clear_s.values["turbidity_ntu"] = 3.5
                buf.enqueue(clear_s)
                transport.flush_buffer(buf, batch_size=1)
            finally:
                transport.close()
                buf.close()
        RESULTS_DIR.mkdir(parents=True, exist_ok=True)
        out_p = RESULTS_DIR / "alarm_triggers.json"
        out_p.write_text(json.dumps(events, indent=2), encoding="utf-8")
        logger.info("Saved %d breach timestamps -> %s", len(events), out_p)
        return 0
    node = settings.nodes[0]
    if not node.has_valid_token():
        raise RuntimeError(f"Missing valid token for {node.token_env_var} in .env")

    main_run = run_latency_and_outage_experiment(
        settings, node, live_count=args.live_count, outage_count=args.outage_count, batch_size=2
    )
    sweep = run_batch_size_sweep(settings, node, batch_sizes=[1, 2, 4, 5, 8, 10, 15],
                                 buffer_depth=args.sweep_depth, repeats=args.sweep_repeats)

    # Optional REST API verification when TB_USERNAME + TB_PASSWORD exist in .env
    tb_user = os.environ.get("TB_USERNAME", "").strip()
    tb_pass = os.environ.get("TB_PASSWORD", "").strip()
    tb_url = os.environ.get("TB_HTTP_URL", "https://eu.thingsboard.cloud").strip()

    server_verification: Dict[str, Any] = {"enabled": False}
    alarm_delay: Dict[str, Any] = {"enabled": False}
    if tb_user and tb_pass:
        try:
            rest = ThingsBoardRestClient(tb_url, tb_user, tb_pass)
            rest.login()
            device_id = rest.get_device_id(node.name)
            time.sleep(2.0)  # allow async persistence to settle
            ts_data = rest.get_timeseries(device_id, "turbidity_ntu,rx_ts", main_run["run_start_ms"], main_run["run_end_ms"], limit=5000)
            server_points = ts_data.get("turbidity_ntu", [])
            # True end-to-end latency: rx_ts is written by the "Add rx_ts" script node in the
            # Root Rule Chain (server clock at ingestion) - see README "Server receipt time".
            rx_map = {int(p["ts"]): float(p["value"]) for p in ts_data.get("rx_ts", [])}
            e2e_raw = [rx_map[t] - t for t in main_run["live_ts"] if t in rx_map]
            expected_set = set(main_run["generated_ts_sample"])
            present_set = {int(p["ts"]) for p in server_points}
            matched = len(expected_set & present_set)
            lost = len(expected_set) - matched
            server_verification = {
                "enabled": True,
                "rows_generated": len(expected_set),
                "rows_present_in_thingsboard": matched,
                "data_loss_count": lost,
                "data_loss_pct": round(100.0 * lost / len(expected_set), 2) if expected_set else 0.0,
                "e2e_latency_ms": asdict(compute_latency_stats(e2e_raw)) if e2e_raw else None,
                "e2e_raw_ms": e2e_raw,
                "e2e_note": ("generation ts -> ThingsBoard rule-engine receipt (rx_ts)" if e2e_raw else
                             "rx_ts key not found: add the 'Add rx_ts' script node to the Root Rule Chain"),
            }
            alarm_delay = {"enabled": True, **run_alarm_delay_experiment(settings, node, rest, events_target=args.alarm_events)}
        except urllib.error.HTTPError as exc:
            hint = (" -> wrong TB_USERNAME/TB_PASSWORD or TB_HTTP_URL. Accounts created with Google sign-in "
                    "have no password: set one in ThingsBoard (Profile -> Change password).") if exc.code == 401 else ""
            logger.warning("REST API login/query failed (HTTP %s)%s Saving MQTT benchmark results without REST stats.", exc.code, hint)
            server_verification = {"enabled": False, "error": f"HTTP {exc.code}"}
            alarm_delay = {"enabled": False, "error": f"HTTP {exc.code}"}
    else:
        logger.info("TB_USERNAME/TB_PASSWORD not set in .env; skipping REST alarm-delay & server row-count readback.")

    summary = {
        "main_run": main_run,
        "batch_sweep": [asdict(p) for p in sweep],
        "server_verification": server_verification,
        "alarm_delay": alarm_delay,
    }
    figs = generate_figures(summary, RESULTS_DIR)

    # Save clean summary without verbose per-tick trace arrays for easy reading
    compact = dict(summary)
    compact["main_run"] = {k: v for k, v in main_run.items() if k not in {"trace_rows", "latencies_raw_ms", "generated_ts_sample", "live_ts"}}
    compact["server_verification"] = {k: v for k, v in server_verification.items() if k != "e2e_raw_ms"}
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    summary_path = RESULTS_DIR / "summary.json"
    summary_path.write_text(json.dumps(compact, indent=2), encoding="utf-8")

    logger.info("Saved benchmark summary -> %s", summary_path)
    for fp in figs:
        logger.info("Saved figure -> %s", fp)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
