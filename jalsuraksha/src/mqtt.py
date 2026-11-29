"""ThingsBoard MQTT over TLS (port 8883) client with QoS 1 confirmation and backoff.

Distinguishes authentication errors from network/broker failures in logs and
enforces exponential reconnect backoff to balance recovery responsiveness against
cellular/TLS reconnection power cost on an ESP32-S3 + SIM7600G-H node.
"""

from __future__ import annotations

from enum import Enum
import json
import logging
import random
import ssl
import threading
import time
from typing import Any, Dict, List, Optional, Sequence

import paho.mqtt.client as mqtt

from database import BufferedRecord, StoreAndForwardBuffer


logger = logging.getLogger("jalsuraksha.mqtt")
TELEMETRY_TOPIC = "v1/devices/me/telemetry"


class LinkState(str, Enum):
    """Explicit connection/resilience state machine for console observability."""

    DISCONNECTED = "DISCONNECTED"
    CONNECTING = "CONNECTING"
    ONLINE = "ONLINE"
    OFFLINE_SIMULATED = "OFFLINE_SIMULATED"
    BACKOFF_WAIT = "BACKOFF_WAIT"
    AUTH_FAILED = "AUTH_FAILED"
    REPLAYING = "REPLAYING"


class ThingsBoardMQTTTransport:
    """Per-node MQTT/TLS transport managing QoS 1 publish and backoff state."""

    def __init__(
        self,
        node_id: str,
        node_name: str,
        host: str,
        port: int,
        access_token: str,
        use_tls: bool = True,
        ca_certs: Optional[str] = None,
        min_backoff_s: float = 2.0,
        max_backoff_s: float = 60.0,
        publish_timeout_s: float = 10.0,
    ) -> None:
        if not access_token:
            raise ValueError(f"Missing ThingsBoard access token for {node_id}")

        self.node_id = node_id
        self.node_name = node_name
        self.host = host
        self.port = port
        self.access_token = access_token
        self.use_tls = use_tls
        self.ca_certs = ca_certs
        self.min_backoff_s = min_backoff_s
        self.max_backoff_s = max_backoff_s
        self.publish_timeout_s = publish_timeout_s

        self.state = LinkState.DISCONNECTED
        self.simulated_outage = False
        self._closing = False
        self.auth_error_reason: Optional[str] = None
        self._current_backoff_s = min_backoff_s
        self._next_attempt_monotonic = 0.0
        self._connected_event = threading.Event()
        self._lock = threading.Lock()

        self._client = self._build_client()

    def _build_client(self) -> mqtt.Client:
        client = mqtt.Client(
            callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
            client_id=f"jalsuraksha-{self.node_id}",
            protocol=mqtt.MQTTv311,
        )
        client.username_pw_set(username=self.access_token, password="")
        if self.use_tls:
            client.tls_set(ca_certs=self.ca_certs, tls_version=ssl.PROTOCOL_TLS_CLIENT)
        client.on_connect = self._on_connect
        client.on_disconnect = self._on_disconnect
        return client

    def _transition(self, new_state: LinkState, detail: str = "") -> None:
        if self.state != new_state:
            logger.info(
                "[STATE] node=%s (%s) %s -> %s%s",
                self.node_id,
                self.node_name,
                self.state.value,
                new_state.value,
                f" ({detail})" if detail else "",
            )
            self.state = new_state

    @staticmethod
    def _is_auth_reason(reason_code: Any) -> bool:
        text = str(reason_code).lower()
        code_val = getattr(reason_code, "value", None)
        return (
            code_val in (4, 5, 134, 135)
            or "bad user name" in text
            or "not authorized" in text
            or "authentication" in text
        )

    def _on_connect(
        self,
        client: mqtt.Client,
        userdata: Any,
        flags: Any,
        reason_code: Any,
        properties: Any = None,
    ) -> None:
        if reason_code == 0:
            self.auth_error_reason = None
            self._current_backoff_s = self.min_backoff_s
            self._next_attempt_monotonic = 0.0
            self._connected_event.set()
            self._transition(LinkState.ONLINE, f"TLS={self.use_tls} host={self.host}:{self.port}")
            return

        self._connected_event.clear()
        # Stop paho's own background retry loop so OUR backoff/state machine is the
        # only thing that decides when to reconnect (loop_stop() is safe here: when
        # called from the network thread it only sets the terminate flag).
        client.loop_stop()
        if self._is_auth_reason(reason_code):
            self.auth_error_reason = str(reason_code)
            self._transition(LinkState.AUTH_FAILED, f"reason={reason_code}")
            logger.error(
                "[MQTT AUTH ERROR] node=%s rejected by broker (%s). Verify access token in .env.",
                self.node_id,
                reason_code,
            )
        else:
            self._schedule_backoff()
            logger.warning(
                "[MQTT NETWORK ERROR] node=%s connect failed (%s); next retry in %.1fs",
                self.node_id,
                reason_code,
                max(0.0, self._next_attempt_monotonic - time.monotonic()),
            )

    def _on_disconnect(
        self,
        client: mqtt.Client,
        userdata: Any,
        disconnect_flags: Any,
        reason_code: Any,
        properties: Any = None,
    ) -> None:
        self._connected_event.clear()
        # paho's loop_start() thread would otherwise reconnect on its own after a real
        # network drop, bypassing the logged exponential backoff below.
        client.loop_stop()
        if self._closing:
            self._transition(LinkState.DISCONNECTED, "shutdown")
        elif self.simulated_outage:
            self._transition(LinkState.OFFLINE_SIMULATED, "outage toggle active")
        elif self.state != LinkState.AUTH_FAILED:
            self._schedule_backoff()
            logger.warning(
                "[MQTT NETWORK DISCONNECT] node=%s reason=%s; backoff=%.1fs",
                self.node_id,
                reason_code,
                self._current_backoff_s,
            )

    def _schedule_backoff(self) -> None:
        # +/-20 % jitter so a fleet of nodes does not reconnect in lock-step when a
        # cell tower comes back (thundering-herd avoidance).
        delay = self._current_backoff_s * random.uniform(0.8, 1.2)
        self._next_attempt_monotonic = time.monotonic() + delay
        self._current_backoff_s = min(self.max_backoff_s, self._current_backoff_s * 2.0)
        self._transition(LinkState.BACKOFF_WAIT, f"wait={delay:.1f}s")

    def set_simulated_outage(self, active: bool) -> None:
        """Enable or clear a simulated cellular backhaul outage."""
        with self._lock:
            self.simulated_outage = active
            if active:
                self._connected_event.clear()
                try:
                    self._client.disconnect()
                except Exception:
                    pass
                self._transition(LinkState.OFFLINE_SIMULATED, "cellular link dropped")
            else:
                self._current_backoff_s = self.min_backoff_s
                self._next_attempt_monotonic = 0.0
                self._transition(LinkState.DISCONNECTED, "cellular link restored")

    def is_connected(self) -> bool:
        return not self.simulated_outage and self._connected_event.is_set()

    def ensure_connected(self, wait_timeout_s: float = 5.0) -> bool:
        """Connect over MQTT/TLS respecting exponential backoff and outage toggle."""
        with self._lock:
            if self.simulated_outage:
                return False
            if self._connected_event.is_set():
                return True
            if self.state == LinkState.AUTH_FAILED:
                return False

            now = time.monotonic()
            if now < self._next_attempt_monotonic:
                return False

            self._transition(LinkState.CONNECTING, f"{self.host}:{self.port}")
            try:
                self._client.loop_stop()
                self._client.connect(self.host, self.port, keepalive=60)
                self._client.loop_start()
            except Exception as exc:
                self._schedule_backoff()
                logger.warning(
                    "[MQTT NETWORK ERROR] node=%s socket/TLS exception: %s (retry in %.1fs)",
                    self.node_id,
                    exc,
                    max(0.0, self._next_attempt_monotonic - time.monotonic()),
                )
                return False

        return self._connected_event.wait(timeout=wait_timeout_s)

    def publish_batch(self, records: Sequence[BufferedRecord]) -> bool:
        """Publish a batch of timestamped records with QoS 1 and await PUBACK."""
        if not records or not self.is_connected():
            return False

        entries: List[Dict[str, object]] = [r.to_thingsboard_entry() for r in records]
        payload = json.dumps(entries[0] if len(entries) == 1 else entries, separators=(",", ":"))
        info = self._client.publish(TELEMETRY_TOPIC, payload=payload, qos=1)
        try:
            info.wait_for_publish(timeout=self.publish_timeout_s)
        except Exception as exc:
            logger.warning("[MQTT PUBLISH TIMEOUT] node=%s err=%s", self.node_id, exc)
            return False

        if info.rc != mqtt.MQTT_ERR_SUCCESS or not info.is_published():
            logger.warning("[MQTT PUBLISH FAILED] node=%s rc=%s", self.node_id, info.rc)
            return False
        return True

    def flush_buffer(self, buffer: StoreAndForwardBuffer, batch_size: int = 25) -> int:
        """Drain pending rows in chronological batches until empty or publish fails."""
        if not self.is_connected():
            return 0

        flushed_total = 0
        # A flush of more than one pending row is a replay after an outage: log every
        # batch at INFO. A single live reading is routine and logged at DEBUG only.
        replay = buffer.get_pending_count(self.node_id) > 1
        t_start = time.monotonic()
        while self.is_connected():
            batch = buffer.fetch_pending_batch(self.node_id, batch_size=batch_size)
            if not batch:
                break

            if len(batch) > 1 or flushed_total > 0:
                self._transition(LinkState.REPLAYING, f"batch={len(batch)}")

            if not self.publish_batch(batch):
                logger.warning(
                    "[REPLAY PAUSED] node=%s flushed=%d before publish failure",
                    self.node_id,
                    flushed_total,
                )
                return flushed_total

            row_ids = [r.row_id for r in batch]
            buffer.mark_synced(row_ids)
            flushed_total += len(batch)
            logger.log(
                logging.INFO if replay else logging.DEBUG,
                "[FLUSH] node=%s replayed=%d rows ts=%d..%d (remaining=%d)",
                self.node_id,
                len(batch),
                batch[0].ts_ms,
                batch[-1].ts_ms,
                buffer.get_pending_count(self.node_id),
            )

        if replay and flushed_total > 0 and self.is_connected():
            dur = time.monotonic() - t_start
            logger.info(
                "[REPLAY COMPLETE] node=%s rows=%d in %.2fs (%.1f msg/s, batch=%d), buffer empty",
                self.node_id, flushed_total, dur, flushed_total / dur if dur > 0 else 0.0, batch_size,
            )
        if flushed_total > 0 and self.is_connected():
            self._transition(LinkState.ONLINE, f"buffer drained ({flushed_total} synced)")
        return flushed_total

    def close(self) -> None:
        """Gracefully close MQTT network loop and socket."""
        self._closing = True
        try:
            self._client.disconnect()
            self._client.loop_stop()
        except Exception:
            pass
