# JalSuraksha — Post-Flood Water Quality Monitoring & Edge Resilience

**Module:** ITS67404 Internet of Things (Assessment Task 3)  
**Group:** Group K  

| S/N | Name | Student ID |
|---|---|---|
| 1 | Bhuwan Shrestha (Group Leader) | 0369962 |
| 2 | Avishkar Tamang | 0369893 |
| 3 | Binam Maharjan | 0369911 |
| 4 | Rashik Thapa Magar | 0370036 |

---

## Project Structure

- `src/` — All Python edge, storage, transport, and benchmarking modules plus SQLite DDL:
  - `src/main.py` — Virtual ESP32-S3 edge runtime (`--mode smoke`, `--mode scripted`, `--mode interactive`, `--node 1..4`)
  - `src/sensors.py` — Physically coupled water-quality & flow simulator (`ph`, `turbidity_ntu`, `tds_ppm`, `water_temp_c`, `flow_lpm`)
  - `src/database.py` — SQLite WAL store-and-forward offline buffer with two-tier eviction, chronological batch replay, and live CLI monitor
  - `src/schema.sql` — Standalone SQLite DDL (`telemetry_buffer`, `buffer_metrics`, WAL pragmas)
  - `src/mqtt.py` — MQTT over TLS (`port 8883`, QoS 1 `PUBACK` verification), exponential reconnect backoff, auth vs. network failure logging
  - `src/config.py` — `.env` loader (no hardcoded tokens) and Bidur Municipality node coordinates
  - `src/benchmark.py` — Quantitative evaluation harness (`latency`, `delivery ratio`, `batch-size sweep`, `alarm trigger test`) and plot generator
- `thingsboard/` — Exported ThingsBoard dashboard (`jalsuraksha_municipal_operations.json`), device profile (`jalsuraksha-esp32-s3.json`), all 6 alarm rules (`alarms/*.json`), and CSV exports (`exports/*.csv`)
- `logs/` — Full outage-and-recovery demonstration console log (`demorun.log`)
- `results/` — Measured benchmark JSON (`summary.json`, `alarm_triggers.json`) and plots (`outage.png`, `throughput.png`, `latency.png`)
- `screenshots/` — Dashboard & demonstration screenshots
- `APPENDIX_A_Task_Allocation.md` — Individual task allocation table

---

## Quick Start

1. Install dependencies (Python 3.10+):
   ```powershell
   pip install paho-mqtt numpy matplotlib
   ```
2. Copy `.env.example` to `.env` and fill in your ThingsBoard host (`mqtt.eu.thingsboard.cloud` / `demo.thingsboard.io`) and device Access Tokens (`TB_TOKEN_NODE_1` .. `TB_TOKEN_NODE_4`).
3. Start all 4 nodes (or a single node) in live interactive mode:
   ```powershell
   python src/main.py
   python src/main.py start node 1
   ```
4. Live interactive commands (type while running):
   - `stop node 1` / `stop node all` / `start node 1` / `start node all`
   - `node 1 ph 6.0` / `node 1 turb 300` / `node 1 tds 600` / `node 1 flow 0`
   - `node 1 intrude` / `node 1 reset` / `outage on` / `outage off` / `status` / `quit`
5. Watch live SQLite database rows in a split terminal:
   ```powershell
   python src/database.py
   ```
6. Run the repeatable scripted outage & recovery demo:
   ```powershell
   python src/main.py scripted --interval 2 --log-file logs/demorun.log
   ```
