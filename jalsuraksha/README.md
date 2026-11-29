# JalSuraksha — Post-Flood Water Quality Monitoring & Edge Resilience

**Module:** ITS67404 Internet of Things — Assessment Task 3  
**Group:** Group K  

| S/N | Name | Student ID |
|---|---|---|
| 1 | Bhuwan Shrestha (Group Leader) | 0369962 |
| 2 | Avishkar Tamang | 0369893 |
| 3 | Binam Maharjan | 0369911 |
| 4 | Rashik Thapa Magar | 0370036 |

---

## 1. Repository Structure

```text
jalsuraksha/
├── README.md                        # Setup and run instructions (this file)
├── APPENDIX_A_Task_Allocation.md    # Group K task allocation matrix
├── .env.example                     # Environment template (copy to .env locally)
├── .gitignore                       # Ignores .env, *.db*, __pycache__/
├── src/
│   ├── main.py                      # 4-node edge runtime (smoke, scripted, interactive)
│   ├── sensors.py                   # Coupled physics simulator (pH, NTU, TDS, temp, flow)
│   ├── database.py                  # SQLite WAL buffer, 2-tier eviction, live viewer
│   ├── schema.sql                   # SQLite DDL, WAL pragmas, covering index
│   ├── mqtt.py                      # MQTT/TLS (8883) client, QoS 1 PUBACK, backoff
│   ├── config.py                    # .env loader and Bidur node coordinates
│   ├── benchmark.py                 # Latency (PUBACK & rx_ts), delivery, sweep benchmarks
│   └── plot_sweep_comparison.py     # Cloud vs. local-loopback batch-sweep figure
├── thingsboard/
│   ├── jalsuraksha-esp32-s3.json    # Device Profile (20 s inactivity timeout + alarms)
│   ├── jalsuraksha_municipal_operations.json  # Two-state ThingsBoard dashboard
│   ├── root_rule_chain.json         # Rule Chain adding server rx_ts timestamp
│   ├── alarms/                      # 6 exported hysteresis alarm rules & alarm CSV
│   └── exports/                     # Exported telemetry & alarm history CSVs
├── logs/
│   └── demorun.log                  # Complete scripted outage-and-recovery log
├── results/
│   ├── summary.json                 # Benchmark summary metrics
│   ├── alarm_triggers.json          # Breach timestamps for 12 REST alarm checks
│   ├── local_loopback_sweep.json    # Unthrottled local broker batch-sweep baseline
│   └── *.png                        # Generated evaluation figures (outage, latency, etc.)
└── screenshots/
    ├── 01_fleet_baseline.png        # Fleet Overview in healthy baseline state
    ├── alarms_active.png            # ThingsBoard Active Unacknowledged alarms log
    ├── alarms_cleared.png           # ThingsBoard Cleared Unacknowledged alarms history
    ├── database_monitor.png         # Split-terminal SQLite WAL live monitor
    ├── fleet_overview.png           # Fleet Overview with active alarm & greyed stale pills
    ├── intrude.png                  # Coupled contamination event in terminal
    ├── node1_critical_backfill.png  # Node Detail CRITICAL gauges + backfilled curves
    ├── node_detail.png              # Node Detail segmented gauges & 30-min dual charts
    ├── node_supply.png              # Supply interruption (0 L/min) trend
    ├── outage_on.png                # Simulated outage with grey GIS pins & edge queue
    └── replay_terminal.png          # Reconnect, chronological batch drain, ONLINE state
```

---

## 2. Prerequisites

- **Python:** 3.10 or newer (developed and tested on Python 3.13)
- **Python packages:**
  ```powershell
  pip install paho-mqtt numpy matplotlib
  ```
- **ThingsBoard Cloud** (`https://eu.thingsboard.cloud`) or self-hosted **ThingsBoard CE**

---

## 3. Environment & Cloud Setup

### Step 3.1 — Configure `.env`
Copy `.env.example` to `.env` in the project root (`jalsuraksha/.env`). Never commit `.env` or share real device tokens:

```powershell
Copy-Item .env.example .env
```

Edit `.env` and fill in your broker details and device Access Tokens:
- `TB_HOST` — e.g., `mqtt.eu.thingsboard.cloud` (or `demo.thingsboard.io`)
- `TB_MQTT_PORT` — `8883`
- `TB_USE_TLS` — `true`
- `TB_TOKEN_NODE_1` .. `TB_TOKEN_NODE_4` — Access Tokens for the 4 Bidur devices
- *(Optional, for REST verification in `benchmark.py`)* `TB_HTTP_URL`, `TB_USERNAME`, `TB_PASSWORD`

### Step 3.2 — ThingsBoard Configuration (if deploying to a fresh tenant)
1. **Device Profile:** Import `thingsboard/jalsuraksha-esp32-s3.json` (includes `inactivityTimeout = 20000 ms` and the 6 hysteresis alarm rules also stored in `thingsboard/alarms/*.json`).
2. **Devices:** Provision 4 devices under profile `JalSuraksha-ESP32-S3`:
   - `Bidur-Node-01-Reservoir` (`27.9165, 85.1422`)
   - `Bidur-Node-02-TankerPoint` (`27.9112, 85.1378`)
   - `Bidur-Node-03-Tubewell` (`27.9058, 85.1465`)
   - `Bidur-Node-04-TapStand` (`27.9094, 85.1510`)
3. **Rule Chain:** Import `thingsboard/root_rule_chain.json` so incoming telemetry is stamped with server-side `rx_ts` for one-way latency evaluation.
4. **Dashboard:** Import `thingsboard/jalsuraksha_municipal_operations.json` (`Fleet Overview` and `Node Detail` states).

---

## 4. How to Run the Project

Run all commands from inside the extracted `jalsuraksha/` root folder.

### A. Quick Connectivity Smoke Test
Publishes one baseline reading per node through SQLite WAL -> MQTT/TLS (port 8883) -> QoS 1 PUBACK -> `synced = 1`, then exits:
```powershell
python src/main.py --mode smoke
```
Or test a single node (`1`–`4`):
```powershell
python src/main.py --mode smoke --node 1
```

### B. Live Interactive Demonstration
Start all 4 virtual Bidur nodes (`5 s` sampling interval by default):
```powershell
python src/main.py
```
Or launch only Node 1 at a 2-second interval:
```powershell
python src/main.py --mode interactive --node 1 --interval 2
```
While running, type any interactive command and press `Enter`:
- `node 1 intrude` (or `intrude 1`) — trigger coupled silt/sewage intrusion (turbidity surge, TDS rise, pH drop, pressure transient)
- `outage on` / `outage off` — toggle simulated cellular blackout (queues rows locally with `synced = 0`, replays chronologically on restore)
- `cut 2` / `restore 2` — cut flow to `0.0 L/min` on Node 2 (triggers `Supply Interruption` after 60 s) / restore flow
- `stop node 2` / `start node 2` (or `stop all` / `start all`) — trigger/recover `Node Inactive` alarm
- `node 1 ph 6.0` / `node 1 turb 300` / `node 1 tds 600` / `node 1 reset` — manual override & reset
- `status` — inspect current transport state, pending queue, synced count, and evictions
- `quit` — clean shutdown

### C. Live SQLite WAL Monitor (Second Terminal)
Open a second terminal in the same directory to watch rows accumulate during outages (`synced = 0`) and flip to `synced = 1` on replay:
```powershell
python src/database.py
```
Optional flags: `--db buffer.db --interval 2.0 --once`.

### D. Repeatable Scripted Outage-and-Recovery Demo
Runs the full 13-minute demonstration timeline (baseline -> intrusion -> all-node outage -> link restore & batched backfill -> supply cut -> final audit) and writes a structured log:
```powershell
python src/main.py --mode scripted --interval 2 --log-file logs/demorun.log
```

### E. Quantitative Benchmarks & Figures
1. Run the 270-reading outage benchmark (`210` live + `60` outage), cloud batch-size sweep (`B in {1,2,4,5,8,10,15}`), REST verification (`rx_ts` & `270/270` row check), and alarm delay measurement:
   ```powershell
   python src/benchmark.py --live-count 210 --outage-count 60 --sweep-depth 100 --sweep-repeats 3 --alarm-events 12
   ```
   Outputs are written to `results/summary.json` and `results/*.png`.
2. Regenerate the cloud vs. local-loopback batch-sweep figure (`results/fig_sweep_compare.png`):
   ```powershell
   python src/plot_sweep_comparison.py
   ```
