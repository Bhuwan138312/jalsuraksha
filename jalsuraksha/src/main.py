"""Step 4 End-to-End Edge Runtime for JalSuraksha (Multi-node + Outage & Replay).

Supports three modes:
1. ``--mode smoke``: Connects all configured nodes over MQTT/TLS (8883), sends one
   baseline sample per node through SQLite -> QoS 1 PUBACK -> synced, and exits.
2. ``--mode scripted``: Runs a repeatable end-to-end demo (baseline -> coupled
   silt/sewage intrusion -> cellular outage with SQLite accumulation -> reconnect
   and batched historical backfill) across all 4 Bidur nodes.
3. ``--mode interactive``: Live demonstration loop where you can type commands
   (``intrude 1``, ``outage on``, ``outage off``, ``cut 2``, ``restore 2``,
   ``status``, ``quit``) while telemetry streams in real time.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import logging
from pathlib import Path
import queue
import sys
sys.dont_write_bytecode = True
import threading
import time
from typing import Dict, List

from config import NodeConfig, Settings, load_settings
from database import StoreAndForwardBuffer
from mqtt import ThingsBoardMQTTTransport
from sensors import TelemetrySample, VirtualEdgeNodeSimulator


def setup_logging(log_file: Path | None = None) -> None:
    handlers: List[logging.Handler] = [logging.StreamHandler(sys.stdout)]
    if log_file is not None:
        log_file.parent.mkdir(parents=True, exist_ok=True)
        handlers.append(logging.FileHandler(log_file, mode="w", encoding="utf-8"))  # fresh log per run

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)-7s | %(message)s",
        datefmt="%H:%M:%S",
        handlers=handlers,
        force=True,
    )


class NodeAgent:
    """Bundles one virtual edge simulator, shared SQLite buffer, and MQTT transport."""

    def __init__(
        self,
        config: NodeConfig,
        settings: Settings,
        buffer: StoreAndForwardBuffer,
        batch_size: int = 2,
    ) -> None:
        self.config = config
        self.buffer = buffer
        self.batch_size = batch_size
        self.sim = VirtualEdgeNodeSimulator(
            config,
            start_wall_ms=int(time.time() * 1000),
        )
        self.transport = ThingsBoardMQTTTransport(
            node_id=config.node_id,
            node_name=config.name,
            host=settings.tb_host,
            port=settings.tb_mqtt_port,
            access_token=config.access_token,
            use_tls=settings.tb_use_tls,
            ca_certs=settings.tb_ca_certs,
        )

    def acquire_and_sync(self, sim_step_s: float = 5.0, wall_ms: int | None = None) -> TelemetrySample:
        """Write-first acquisition to SQLite followed by live publish / batch flush."""
        pending_before = self.buffer.get_pending_count(self.config.node_id)
        rssi = -120 if self.transport.simulated_outage else -74
        ts_now_ms = wall_ms if wall_ms is not None else int(time.time() * 1000)

        sample = self.sim.step(
            dt_s=sim_step_s,
            ts_ms=ts_now_ms,
            rssi_dbm=rssi,
            buffer_depth=pending_before + (1 if self.transport.simulated_outage else 0),
        )
        # 1. SQLite is ALWAYS source of truth before any network attempt
        self.buffer.enqueue(sample)
        pending_now = self.buffer.get_pending_count(self.config.node_id)

        # 2. Attempt MQTT connect & chronological batch drain
        connected = self.transport.ensure_connected(wait_timeout_s=4.0)
        flushed = 0
        if connected:
            flushed = self.transport.flush_buffer(self.buffer, batch_size=self.batch_size)
            pending_now = self.buffer.get_pending_count(self.config.node_id)

        v = sample.values
        tag = ",".join(sample.events) if sample.events else "baseline"
        logging.info(
            "[TELEMETRY] %-25s state=%-17s pH=%.2f Turb=%.1f TDS=%.0f Flow=%.1f buf=%d synced_now=%d [%s]",
            self.config.name,
            self.transport.state.value,
            v["ph"],
            v["turbidity_ntu"],
            v["tds_ppm"],
            v["flow_lpm"],
            pending_now,
            flushed,
            tag,
        )
        return sample


def build_agents(
    settings: Settings,
    max_rows: int = 2500,
    batch_size: int = 2,
    node_numbers: List[int] | None = None,
) -> tuple[StoreAndForwardBuffer, Dict[str, NodeAgent]]:
    selected_nodes = settings.nodes
    if node_numbers:
        wanted_ids = {f"node-{num}" for num in node_numbers}
        selected_nodes = [n for n in settings.nodes if n.node_id in wanted_ids]
        if not selected_nodes:
            raise ValueError(f"No matching nodes for {node_numbers}. Valid numbers: 1..{len(settings.nodes)}")

    missing = [n.token_env_var for n in selected_nodes if not n.has_valid_token()]
    if missing:
        raise RuntimeError(f"Missing real ThingsBoard tokens in .env for: {', '.join(missing)}")

    buffer = StoreAndForwardBuffer(settings.db_path, max_rows_per_node=max_rows)
    agents = {
        node.node_id: NodeAgent(node, settings, buffer, batch_size=batch_size)
        for node in selected_nodes
    }
    return buffer, agents


def run_smoke_test(settings: Settings, node_numbers: List[int] | None = None) -> int:
    buffer, agents = build_agents(settings, node_numbers=node_numbers)
    try:
        logging.info("=== Running MQTT/TLS Smoke Test (%d nodes -> %s:%d) ===", len(agents), settings.tb_host, settings.tb_mqtt_port)
        for agent in agents.values():
            agent.acquire_and_sync(sim_step_s=5.0)
            stats = buffer.get_stats(agent.config.node_id)
            if stats.pending_count != 0:
                logging.error("Smoke test failed for %s: pending=%d", agent.config.name, stats.pending_count)
                return 1
        logging.info("=== Smoke Test PASSED: all %d nodes connected over TLS and confirmed QoS 1 PUBACK ===", len(agents))
        return 0
    finally:
        for agent in agents.values():
            agent.transport.close()
        buffer.close()


# Repeatable live-demonstration timeline (seconds after start). Every contamination
# value comes from the physics model - nothing is hard-coded - so the demo shows the
# genuine coupled response (Task 3, section D: hard-coded triggers are not allowed).
DEMO_TIMELINE = [
    (0,   "log",        None,     "Steps 1-2: baseline telemetry from all Bidur nodes"),
    (60,  "intrude",    "node-1", "Step 3: rainfall-triggered silt/sewage intrusion at the reservoir outlet"),
    (240, "outage_on",  "all",    "Step 5: cellular backhaul lost on every node (readings keep buffering in SQLite)"),
    (360, "outage_off", "all",    "Step 6: backhaul restored -> automatic reconnect and batched historical backfill"),
    (420, "cut",        "node-2", "Supply interruption at the tanker filling point (flow = 0 L/min)"),
    (510, "restore",    "node-2", "Supply restored at the tanker filling point"),
    (600, "intrude_small", "node-3", "Minor silt event at the tubewell (Warning only, no Critical)"),
    (780, "end",        None,     "End of scripted demonstration"),
]


def run_scripted_demo(settings: Settings, interval_s: float = 5.0, node_numbers: List[int] | None = None) -> int:
    """Run the 13-minute repeatable demo in REAL time (simulation step = wall interval)."""
    buffer, agents = build_agents(settings, node_numbers=node_numbers)
    timeline = list(DEMO_TIMELINE)
    try:
        logging.info("=== Starting Scripted Demo: %d nodes, interval=%.1fs, duration=%ds ===",
                     len(agents), interval_s, timeline[-1][0])
        t0 = time.monotonic()
        while True:
            elapsed = time.monotonic() - t0
            while timeline and timeline[0][0] <= elapsed:
                _, action, target, msg = timeline.pop(0)
                logging.info(">>> [DEMO t=%03ds] %s <<<", int(elapsed), msg)
                targets = list(agents) if target == "all" else ([target] if target in agents else [])
                for nid in targets:
                    ag = agents[nid]
                    if action == "intrude":
                        # tau_rise 90 s -> turbidity passes 50 NTU (Warning) then 200 NTU
                        # (Critical) visibly; peak ~4 min after onset; washout tau 15 min
                        ag.sim.trigger_intrusion(peak_turbidity_delta=460.0, sewage_fraction=0.85,
                                                 tau_rise_s=90.0, tau_decay_s=900.0)
                    elif action == "intrude_small":
                        ag.sim.trigger_intrusion(peak_turbidity_delta=90.0, sewage_fraction=0.4,
                                                 tau_rise_s=60.0, tau_decay_s=300.0)
                    elif action == "outage_on":
                        ag.transport.set_simulated_outage(True)
                    elif action == "outage_off":
                        ag.transport.set_simulated_outage(False)
                    elif action == "cut":
                        ag.sim.start_supply_interruption()
                    elif action == "restore":
                        ag.sim.restore_supply()
                if action == "end":
                    timeline = None
                    break
            if timeline is None:
                break
            for ag in agents.values():
                ag.acquire_and_sync(sim_step_s=interval_s)
            sleep_left = interval_s - ((time.monotonic() - t0) % interval_s)
            time.sleep(max(0.05, sleep_left))

        logging.info("=== Final Buffer Audit ===")
        for node_id, ag in agents.items():
            st = buffer.get_stats(node_id)
            ratio = 100.0 * st.total_synced / st.total_enqueued if st.total_enqueued else 0.0
            logging.info("  %s: generated=%d synced=%d pending=%d evicted=%d delivery=%.1f%%",
                         ag.config.name, st.total_enqueued, st.total_synced,
                         st.pending_count, st.total_evicted, ratio)
        return 0
    finally:
        for agent in agents.values():
            agent.transport.close()
        buffer.close()


def _input_reader(cmd_queue: "queue.Queue[str]", stop_event: threading.Event) -> None:
    while not stop_event.is_set():
        try:
            line = input()
        except EOFError:
            break
        cmd_queue.put(line.strip())
        if line.strip().lower() in {"quit", "exit", "q"}:
            break


KEY_ALIASES = {
    "ph": "ph",
    "turb": "turbidity_ntu",
    "turbidity": "turbidity_ntu",
    "turbidity_ntu": "turbidity_ntu",
    "tds": "tds_ppm",
    "tds_ppm": "tds_ppm",
    "temp": "water_temp_c",
    "water_temp_c": "water_temp_c",
    "flow": "flow_lpm",
    "flow_lpm": "flow_lpm",
}

INTERACTIVE_HELP = (
    "\nSimple commands (type anytime + Enter):\n"
    "  start node <1-4|all>      / start <1-4|all>  -> start/resume node(s)\n"
    "  stop node <1-4|all>       / stop <1-4|all>   -> stop node(s) (triggers Node Inactive)\n"
    "  node <1-4> <sensor> <val>                    -> set ph|turb|tds|temp|flow (e.g. node 1 ph 6.0)\n"
    "  node <1-4> intrude        / intrude <1-4>    -> trigger coupled silt/sewage intrusion\n"
    "  node <1-4> reset          / reset <1-4>      -> clear manual overrides back to normal\n"
    "  outage [1-4] on|off                          -> toggle cellular outage (SQLite buffering)\n"
    "  boost <1-4> <key> <delta> / cut|restore <1-4>\n"
    "  status | help | quit\n"
)


def _resolve_targets(token: str, agents: Dict[str, NodeAgent]) -> List[str]:
    """Resolve 'all' or '1'..'4' (or 'node-1') to active agent IDs."""
    if token == "all":
        return list(agents.keys())
    nid = token if token.startswith("node-") else f"node-{token}"
    if nid in agents:
        return [nid]
    print(f"Node '{token}' is not in this terminal (running here: {', '.join(agents.keys())})")
    return []


def _set_node_paused(nid: str, paused: bool, agents: Dict[str, NodeAgent], paused_nodes: set[str]) -> None:
    ag = agents[nid]
    if paused:
        paused_nodes.add(nid)
        ag.transport.set_simulated_outage(True)
        logging.info(">>> [CMD] Stopped %s (will go Inactive after ThingsBoard timeout) <<<", ag.config.name)
    else:
        paused_nodes.discard(nid)
        ag.transport.set_simulated_outage(False)
        logging.info(">>> [CMD] Started %s <<<", ag.config.name)


def _apply_sensor_value(nid: str, key_token: str, raw_val: str, agents: Dict[str, NodeAgent], is_delta: bool = False) -> None:
    if key_token not in KEY_ALIASES:
        print(f"Unknown sensor '{key_token}'. Use: ph, turb, tds, temp, flow")
        return
    try:
        num = float(raw_val)
    except ValueError:
        print(f"Invalid number '{raw_val}'. Example: node 1 ph 6.0")
        return
    target_key = KEY_ALIASES[key_token]
    if is_delta:
        agents[nid].sim.adjust_sensor(target_key, num)
        logging.info(">>> [CMD] Adjusted %s on %s by %+.2f <<<", target_key, nid, num)
    else:
        agents[nid].sim.set_sensor_override(target_key, num)
        logging.info(">>> [CMD] Set %s on %s to %.2f <<<", target_key, nid, num)


def _handle_command(
    raw: str,
    agents: Dict[str, NodeAgent],
    buffer: StoreAndForwardBuffer,
    paused_nodes: set[str],
) -> bool:
    """Process one interactive CLI command. Returns False if user requested quit."""
    parts = raw.lower().split()
    if not parts:
        return True
    cmd = parts[0]

    if cmd in {"quit", "exit", "q"}:
        return False
    if cmd == "help":
        print(INTERACTIVE_HELP)
        return True
    if cmd == "status":
        for nid, ag in agents.items():
            st = buffer.get_stats(nid)
            logging.info(
                "[STATUS] %s state=%s pending=%d synced=%d evicted=%d",
                ag.config.name, ag.transport.state.value, st.pending_count, st.total_synced, st.total_evicted,
            )
        return True

    # Support both "start node 1" / "stop node all" and short "start 1" / "stop all"
    if cmd in {"start", "stop"} and len(parts) in {2, 3}:
        target_tok = parts[2] if (len(parts) == 3 and parts[1] == "node") else (parts[1] if len(parts) == 2 else "")
        if target_tok:
            for nid in _resolve_targets(target_tok, agents):
                _set_node_paused(nid, paused=(cmd == "stop"), agents=agents, paused_nodes=paused_nodes)
            return True

    # Support natural "node 1 ph 6.0", "node 1 intrude", "node 1 stop", "node 1 outage on"
    if cmd == "node" and len(parts) >= 3:
        targets = _resolve_targets(parts[1], agents)
        if not targets:
            return True
        nid = targets[0]
        action = parts[2]
        if action in {"start", "stop"} and len(parts) == 3:
            _set_node_paused(nid, paused=(action == "stop"), agents=agents, paused_nodes=paused_nodes)
        elif action == "intrude" and len(parts) == 3:
            agents[nid].sim.trigger_intrusion(peak_turbidity_delta=460.0, tau_rise_s=90.0, tau_decay_s=900.0)
            logging.info(">>> [CMD] Intrusion triggered on %s <<<", nid)
        elif action == "reset" and len(parts) == 3:
            agents[nid].sim.clear_manual_controls()
            logging.info(">>> [CMD] Cleared manual overrides on %s <<<", nid)
        elif action == "outage" and len(parts) == 4 and parts[3] in {"on", "off"}:
            agents[nid].transport.set_simulated_outage(parts[3] == "on")
        elif len(parts) == 4:
            _apply_sensor_value(nid, action, parts[3], agents, is_delta=False)
        else:
            print(f"Unknown node command: {raw}")
        return True

    if cmd == "outage" and len(parts) == 2 and parts[1] in {"on", "off"}:
        active = parts[1] == "on"
        for ag in agents.values():
            ag.transport.set_simulated_outage(active)
        return True
    if cmd == "outage" and len(parts) == 3 and parts[2] in {"on", "off"}:
        for nid in _resolve_targets(parts[1], agents):
            agents[nid].transport.set_simulated_outage(parts[2] == "on")
        return True
    if cmd == "intrude" and len(parts) == 2:
        for nid in _resolve_targets(parts[1], agents):
            agents[nid].sim.trigger_intrusion(peak_turbidity_delta=460.0, tau_rise_s=90.0, tau_decay_s=900.0)
            logging.info(">>> [CMD] Intrusion triggered on %s <<<", nid)
        return True
    if cmd in {"boost", "set"} and len(parts) == 4:
        for nid in _resolve_targets(parts[1], agents):
            _apply_sensor_value(nid, parts[2], parts[3], agents, is_delta=(cmd == "boost"))
        return True
    if cmd in {"reset", "cut", "restore"} and len(parts) == 2:
        for nid in _resolve_targets(parts[1], agents):
            if cmd == "reset":
                agents[nid].sim.clear_manual_controls()
                logging.info(">>> [CMD] Cleared manual overrides on %s <<<", nid)
            elif cmd == "cut":
                agents[nid].sim.start_supply_interruption()
                logging.info(">>> [CMD] Supply cut on %s <<<", nid)
            else:
                agents[nid].sim.restore_supply()
                logging.info(">>> [CMD] Supply restored on %s <<<", nid)
        return True

    print(f"Unknown command: {raw} (type 'help' for examples)")
    return True


def run_interactive_demo(settings: Settings, interval_s: float = 5.0, node_numbers: List[int] | None = None) -> int:
    buffer, agents = build_agents(settings, node_numbers=node_numbers)
    paused_nodes: set[str] = set()
    cmd_queue: "queue.Queue[str]" = queue.Queue()
    stop_event = threading.Event()
    threading.Thread(target=_input_reader, args=(cmd_queue, stop_event), daemon=True).start()

    print(INTERACTIVE_HELP)
    try:
        while not stop_event.is_set():
            while not cmd_queue.empty():
                if not _handle_command(cmd_queue.get_nowait(), agents, buffer, paused_nodes):
                    stop_event.set()
                    break

            if stop_event.is_set():
                break
            for nid, ag in agents.items():
                if nid not in paused_nodes:
                    ag.acquire_and_sync(sim_step_s=interval_s)
            time.sleep(interval_s)
        return 0
    except KeyboardInterrupt:
        return 0
    finally:
        stop_event.set()
        for agent in agents.values():
            agent.transport.close()
        buffer.close()


def _parse_launch_args(argv: List[str]) -> argparse.Namespace:
    """Parse both flag-based args and natural shortcuts like 'start node 1' or 'start all'."""
    parser = argparse.ArgumentParser(description="JalSuraksha End-to-End Edge Runtime")
    parser.add_argument("words", nargs="*", help="Optional shortcut: start all | start node 1 | smoke | scripted")
    parser.add_argument("--mode", choices=["smoke", "scripted", "interactive"], default="interactive")
    parser.add_argument("--node", type=int, nargs="+", default=None, help="Run specific node(s) 1-4 (e.g. --node 1)")
    parser.add_argument("--interval", type=float, default=5.0, help="Seconds between cycles (default: 5)")
    parser.add_argument("--log-file", type=Path, default=None, help="Optional console log output path")
    args = parser.parse_args(argv)

    words = [w.lower() for w in args.words]
    if words:
        if words[0] in {"smoke", "scripted", "interactive"}:
            args.mode = words[0]
            words = words[1:]
        elif words[0] == "start":
            args.mode = "interactive"
            words = words[1:]
        if words and words[0] in {"node", "nodes"}:
            words = words[1:]
        if words and words[0] != "all":
            nums = []
            for w in words:
                if w.isdigit():
                    nums.append(int(w))
                else:
                    parser.error(f"Unrecognized argument: {w}")
            args.node = nums
    return args


def main(argv: List[str] | None = None) -> int:
    args = _parse_launch_args(sys.argv[1:] if argv is None else argv)
    setup_logging(args.log_file)
    settings = load_settings()

    if args.mode == "smoke":
        return run_smoke_test(settings, node_numbers=args.node)
    if args.mode == "scripted":
        return run_scripted_demo(settings, interval_s=args.interval, node_numbers=args.node)
    return run_interactive_demo(settings, interval_s=args.interval, node_numbers=args.node)


if __name__ == "__main__":
    raise SystemExit(main())
