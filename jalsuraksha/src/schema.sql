-- JalSuraksha Edge Resilience Buffer Schema (SQLite 3, WAL Mode)
-- Stores every telemetry reading locally BEFORE any MQTT publish attempt.

PRAGMA journal_mode = WAL;
PRAGMA synchronous = NORMAL;
PRAGMA busy_timeout = 10000;
PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS telemetry_buffer (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    node_id         TEXT    NOT NULL,
    ts_ms           INTEGER NOT NULL,
    payload_json    TEXT    NOT NULL,
    synced          INTEGER NOT NULL DEFAULT 0 CHECK (synced IN (0, 1)),
    created_at_ms   INTEGER NOT NULL,
    synced_at_ms    INTEGER
);

-- Fast chronological lookup of unsynced rows per node for ordered batch replay
CREATE INDEX IF NOT EXISTS idx_buffer_node_pending
    ON telemetry_buffer (node_id, synced, ts_ms, id);

-- Tracks cumulative eviction and flush counters per node for observability
CREATE TABLE IF NOT EXISTS buffer_metrics (
    node_id             TEXT    PRIMARY KEY,
    total_enqueued      INTEGER NOT NULL DEFAULT 0,
    total_synced        INTEGER NOT NULL DEFAULT 0,
    total_evicted       INTEGER NOT NULL DEFAULT 0,
    last_eviction_ms    INTEGER
);
