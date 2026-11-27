"""Environment and node configuration loader for JalSuraksha.

Loads credentials and runtime settings from a local `.env` file (and process
environment variables) so no Access Tokens or passwords are ever hardcoded.
"""

from __future__ import annotations

from dataclasses import dataclass
import os
from pathlib import Path
import sys
sys.dont_write_bytecode = True
from typing import Dict, List, Optional


BASE_DIR = Path(__file__).resolve().parent.parent


def load_dotenv(env_path: Optional[Path] = None) -> Dict[str, str]:
    """Load key=value pairs from a `.env` file into ``os.environ`` if unset.

    Existing process environment variables take precedence over `.env`.
    """
    path = env_path or (BASE_DIR / ".env")
    loaded: Dict[str, str] = {}
    if not path.exists():
        return loaded

    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip().strip('"').strip("'")
        if key:
            loaded[key] = value
            os.environ.setdefault(key, value)
    return loaded


@dataclass(frozen=True)
class NodeConfig:
    """Static metadata and credentials for a simulated ESP32-S3 water node."""

    node_id: str
    name: str
    site_type: str
    latitude: float
    longitude: float
    token_env_var: str
    baseline_ph: float
    baseline_turbidity_ntu: float
    baseline_tds_ppm: float
    baseline_temp_c: float
    baseline_flow_lpm: float

    @property
    def access_token(self) -> str:
        """Return the ThingsBoard Access Token from environment variables."""
        return os.environ.get(self.token_env_var, "").strip()

    def has_valid_token(self) -> bool:
        """Return True if a non-placeholder access token is configured."""
        token = self.access_token
        return bool(token) and not token.startswith("REPLACE_WITH_")


@dataclass(frozen=True)
class Settings:
    """Global runtime configuration loaded from `.env`."""

    tb_host: str
    tb_mqtt_port: int
    tb_use_tls: bool
    tb_ca_certs: Optional[str]
    db_path: Path
    nodes: List[NodeConfig]


# Bidur Municipality, Nuwakot, Nepal deployment sites aligned with Task 2 Fig. 3.2
DEFAULT_NODES: List[NodeConfig] = [
    NodeConfig(
        node_id="node-1",
        name="Bidur-Node-01-Reservoir",
        site_type="Reservoir outlet",
        latitude=27.9165,
        longitude=85.1422,
        token_env_var="TB_TOKEN_NODE_1",
        baseline_ph=7.25,
        baseline_turbidity_ntu=3.4,
        baseline_tds_ppm=165.0,
        baseline_temp_c=19.2,
        baseline_flow_lpm=14.5,
    ),
    NodeConfig(
        node_id="node-2",
        name="Bidur-Node-02-TankerPoint",
        site_type="Tanker filling point",
        latitude=27.9112,
        longitude=85.1378,
        token_env_var="TB_TOKEN_NODE_2",
        baseline_ph=7.18,
        baseline_turbidity_ntu=4.1,
        baseline_tds_ppm=182.0,
        baseline_temp_c=20.0,
        baseline_flow_lpm=12.8,
    ),
    NodeConfig(
        node_id="node-3",
        name="Bidur-Node-03-Tubewell",
        site_type="Tubewell head",
        latitude=27.9058,
        longitude=85.1465,
        token_env_var="TB_TOKEN_NODE_3",
        baseline_ph=7.05,
        baseline_turbidity_ntu=2.8,
        baseline_tds_ppm=210.0,
        baseline_temp_c=18.6,
        baseline_flow_lpm=10.5,
    ),
    NodeConfig(
        node_id="node-4",
        name="Bidur-Node-04-TapStand",
        site_type="Public tap stand",
        latitude=27.9094,
        longitude=85.1510,
        token_env_var="TB_TOKEN_NODE_4",
        baseline_ph=7.30,
        baseline_turbidity_ntu=3.8,
        baseline_tds_ppm=175.0,
        baseline_temp_c=19.8,
        baseline_flow_lpm=11.4,
    ),
]


def load_settings(env_path: Optional[Path] = None) -> Settings:
    """Load `.env` and construct immutable ``Settings``."""
    load_dotenv(env_path)
    ca_certs = os.environ.get("TB_CA_CERTS", "").strip() or None
    use_tls = os.environ.get("TB_USE_TLS", "true").strip().lower() in {"1", "true", "yes"}
    return Settings(
        tb_host=os.environ.get("TB_HOST", "demo.thingsboard.io").strip(),
        tb_mqtt_port=int(os.environ.get("TB_MQTT_PORT", "8883")),
        tb_use_tls=use_tls,
        tb_ca_certs=ca_certs,
        db_path=Path(os.environ.get("SQLITE_DB_PATH", str(BASE_DIR / "buffer.db"))),
        nodes=DEFAULT_NODES,
    )
