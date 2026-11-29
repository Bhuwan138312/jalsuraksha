"""Physically coupled water-quality and flow simulator for a virtual ESP32-S3 node.

Models all five required parameters (pH, turbidity_ntu, tds_ppm, water_temp_c,
flow_lpm) plus node coordinates and link health metadata. Intrusion events follow a
realistic rainfall-triggered hydrograph (fast rise, peak, slow exponential washout)
with physically coupled multi-parameter responses rather than independent random noise.
"""

from __future__ import annotations

from dataclasses import dataclass, field
import math
import random
from typing import Dict, List, Optional

from config import NodeConfig


@dataclass
class IntrusionEvent:
    """Represents a rainfall-triggered silt/sewage intrusion pulse.

    Uses a normalized bi-exponential hydrograph:
        h(dt) = (exp(-dt / tau_decay_s) - exp(-dt / tau_rise_s)) / norm_factor
    so that h(0) = 0, peak(h) = 1.0, rise takes minutes, and washout decays
    exponentially over tens of minutes to hours.
    """

    start_sim_s: float
    peak_turbidity_delta: float = 420.0
    sewage_fraction: float = 0.75  # 0..1 organic/sewage richness driving pH & TDS coupling
    tau_rise_s: float = 180.0      # ~3 min fast rise constant
    tau_decay_s: float = 1800.0    # ~30 min exponential washout constant
    transient_duration_s: float = 120.0
    transient_amplitude_lpm: float = 4.5

    def __post_init__(self) -> None:
        if self.tau_decay_s <= self.tau_rise_s:
            raise ValueError("tau_decay_s must be strictly greater than tau_rise_s")
        # Time of peak for bi-exponential: t_p = (r*d/(d-r)) * ln(d/r)
        t_peak = (
            (self.tau_rise_s * self.tau_decay_s)
            / (self.tau_decay_s - self.tau_rise_s)
            * math.log(self.tau_decay_s / self.tau_rise_s)
        )
        raw_peak = math.exp(-t_peak / self.tau_decay_s) - math.exp(-t_peak / self.tau_rise_s)
        self._norm_factor = raw_peak if raw_peak > 0 else 1.0

    def intensity(self, sim_time_s: float) -> float:
        """Return normalized intrusion intensity in [0.0, 1.0] at ``sim_time_s``."""
        dt = sim_time_s - self.start_sim_s
        if dt <= 0.0:
            return 0.0
        raw = math.exp(-dt / self.tau_decay_s) - math.exp(-dt / self.tau_rise_s)
        return max(0.0, min(1.0, raw / self._norm_factor))

    def flow_transient(self, sim_time_s: float) -> float:
        """Return damped pressure-transient flow perturbation (L/min) at breach onset."""
        dt = sim_time_s - self.start_sim_s
        if dt < 0.0 or dt > self.transient_duration_s:
            return 0.0
        envelope = math.exp(-dt / (self.transient_duration_s * 0.35))
        oscillation = math.sin(2.0 * math.pi * dt / max(20.0, self.transient_duration_s * 0.4))
        return self.transient_amplitude_lpm * envelope * oscillation

    def is_active(self, sim_time_s: float, cutoff: float = 1e-3) -> bool:
        dt = sim_time_s - self.start_sim_s
        return dt <= self.tau_rise_s * 2.0 or self.intensity(sim_time_s) > cutoff


@dataclass
class SupplyInterruption:
    """Represents a total pipe supply interruption (flow drops to 0.0 L/min)."""

    start_sim_s: float
    end_sim_s: Optional[float] = None  # None means active until manually cleared

    def is_active(self, sim_time_s: float) -> bool:
        if sim_time_s < self.start_sim_s:
            return False
        return self.end_sim_s is None or sim_time_s < self.end_sim_s


@dataclass
class TelemetrySample:
    """Single virtual edge reading formatted for SQLite persistence and ThingsBoard."""

    node_id: str
    ts_ms: int
    sim_time_s: float
    values: Dict[str, float]
    events: List[str] = field(default_factory=list)

    def to_thingsboard_payload(self) -> Dict[str, object]:
        """Return explicit client-timestamped payload required by ThingsBoard."""
        return {"ts": self.ts_ms, "values": self.values}


class VirtualEdgeNodeSimulator:
    """Physically coupled telemetry generator simulating an ESP32-S3 JalSuraksha node."""

    # Physical constants & coupling parameters (documented for manuscript justification)
    PH_FLOOR = 5.55               # Organic acid buffering floor under severe sewage ingress
    PH_MAX_DROP = 1.65            # Asymptotic pH drop at saturation
    PH_HALF_SAT_NTU = 180.0       # Turbidity excess causing 50% of max pH depression
    TDS_COUPLING_PPM_PER_NTU = 0.95  # Dissolved ionic load per NTU of silt/sewage ingress

    def __init__(
        self,
        config: NodeConfig,
        seed: Optional[int] = None,
        start_wall_ms: int = 1_795_000_000_000,
    ) -> None:
        self.config = config
        self.rng = random.Random(seed if seed is not None else hash(config.node_id) & 0xFFFFFFFF)
        self.start_wall_ms = start_wall_ms
        self.sim_time_s = 0.0

        # Smooth AR(1) state variables so baseline readings drift naturally, not white noise
        self._turb_drift = 0.0
        self._tds_drift = 0.0
        self._ph_drift = 0.0
        self._flow_drift = 0.0
        self._temp_noise = 0.0

        self._intrusions: List[IntrusionEvent] = []
        self._interruptions: List[SupplyInterruption] = []
        self._sensor_offsets: Dict[str, float] = {}
        self._sensor_overrides: Dict[str, float] = {}
        self._manual_wave: Dict[str, float] = {}

    # (min_wave_std, rel_wave_std, jitter_ratio, lo, hi, decimals, keep_zero_exact)
    _MANUAL_SPECS = {
        "ph": (0.11, 0.0, 0.15, 0.0, 14.0, 2, False),
        "turbidity_ntu": (2.5, 0.03, 0.15, 0.0, 1000.0, 1, True),
        "tds_ppm": (7.0, 0.025, 0.15, 0.0, 2500.0, 0, True),
        "water_temp_c": (0.30, 0.0, 0.15, 0.0, 50.0, 1, False),
        "flow_lpm": (0.6, 0.04, 0.15, 0.0, 60.0, 1, True),
    }

    def adjust_sensor(self, key: str, delta: float) -> None:
        """Add a persistent delta offset to a sensor parameter for live demo testing."""
        self._sensor_offsets[key] = self._sensor_offsets.get(key, 0.0) + delta

    def set_sensor_override(self, key: str, value: float) -> None:
        """Target a sensor parameter value with realistic ongoing fluctuation."""
        self._sensor_overrides[key] = value

    def clear_manual_controls(self) -> None:
        """Remove all manual offsets, overrides, intrusions, and flow cuts, returning to baseline physics."""
        self._sensor_offsets.clear()
        self._sensor_overrides.clear()
        self._manual_wave.clear()
        self._intrusions.clear()
        self._interruptions.clear()

    def trigger_intrusion(
        self,
        peak_turbidity_delta: float = 420.0,
        sewage_fraction: float = 0.75,
        tau_rise_s: float = 180.0,
        tau_decay_s: float = 1800.0,
    ) -> IntrusionEvent:
        """Schedule an intrusion event starting at the current simulation time."""
        event = IntrusionEvent(
            start_sim_s=self.sim_time_s,
            peak_turbidity_delta=peak_turbidity_delta,
            sewage_fraction=max(0.1, min(1.0, sewage_fraction)),
            tau_rise_s=tau_rise_s,
            tau_decay_s=tau_decay_s,
        )
        self._intrusions.append(event)
        return event

    def start_supply_interruption(self, duration_s: Optional[float] = None) -> SupplyInterruption:
        """Drop flow to 0.0 L/min starting now (optionally for a fixed duration)."""
        end_s = (self.sim_time_s + duration_s) if duration_s is not None else None
        interruption = SupplyInterruption(start_sim_s=self.sim_time_s, end_sim_s=end_s)
        self._interruptions.append(interruption)
        return interruption

    def restore_supply(self) -> None:
        """End any open-ended supply interruption at the current simulation time."""
        for item in self._interruptions:
            if item.end_sim_s is None and item.start_sim_s <= self.sim_time_s:
                item.end_sim_s = self.sim_time_s

    @staticmethod
    def _ar1_step(state: float, rho: float, sigma: float, rng: random.Random) -> float:
        return rho * state + rng.gauss(0.0, sigma)

    def step(
        self,
        dt_s: float = 5.0,
        ts_ms: Optional[int] = None,
        rssi_dbm: int = -74,
        buffer_depth: int = 0,
    ) -> TelemetrySample:
        """Advance simulation by ``dt_s`` seconds and emit one coupled reading."""
        self.sim_time_s += dt_s
        t = self.sim_time_s
        wall_ms = ts_ms if ts_ms is not None else int(self.start_wall_ms + t * 1000.0)

        # Prune finished intrusions while keeping recent ones for diagnostics
        self._intrusions = [ev for ev in self._intrusions if ev.is_active(t)]

        # 1. Compute combined intrusion forcing across active events
        excess_turbidity = 0.0
        effective_sewage_load = 0.0
        flow_transient = 0.0
        active_labels: List[str] = []

        for ev in self._intrusions:
            h = ev.intensity(t)
            delta_ntu = ev.peak_turbidity_delta * h
            excess_turbidity += delta_ntu
            effective_sewage_load += delta_ntu * ev.sewage_fraction
            flow_transient += ev.flow_transient(t)
            if h > 0.01:
                active_labels.append("intrusion")

        # 2. Update smooth AR(1) baseline variations
        self._turb_drift = self._ar1_step(self._turb_drift, 0.85, 0.25, self.rng)
        self._tds_drift = self._ar1_step(self._tds_drift, 0.90, 2.2, self.rng)
        self._ph_drift = self._ar1_step(self._ph_drift, 0.88, 0.02, self.rng)
        self._flow_drift = self._ar1_step(self._flow_drift, 0.85, 0.35, self.rng)
        self._temp_noise = self._ar1_step(self._temp_noise, 0.90, 0.08, self.rng)

        # 3. Turbidity (NTU, 1 dp): baseline [2..8] + rainfall silt/sewage hydrograph
        base_turb = max(2.0, min(8.0, self.config.baseline_turbidity_ntu + self._turb_drift))
        turbidity_ntu = round(max(0.5, base_turb + excess_turbidity), 1)

        # 4. TDS (ppm, 0 dp): baseline [120..250] + coupled dissolved load from ingress
        base_tds = max(120.0, min(250.0, self.config.baseline_tds_ppm + self._tds_drift))
        coupled_tds = effective_sewage_load * self.TDS_COUPLING_PPM_PER_NTU
        tds_ppm = round(max(50.0, base_tds + coupled_tds), 0)

        # 5. pH (2 dp): baseline [6.8..7.6] - non-linear Michaelis-Menten depression w/ floor
        base_ph = max(6.8, min(7.6, self.config.baseline_ph + self._ph_drift))
        ph_drop = self.PH_MAX_DROP * (
            effective_sewage_load / (effective_sewage_load + self.PH_HALF_SAT_NTU)
        )
        ph = round(max(self.PH_FLOOR, min(8.8, base_ph - ph_drop)), 2)

        # 6. Water temperature (°C, 1 dp): 24-hour diurnal cycle in [16..24] + noise
        hour_of_day = ((wall_ms / 1000.0) % 86400.0) / 3600.0
        diurnal = 2.6 * math.sin(2.0 * math.pi * (hour_of_day - 10.0) / 24.0)
        water_temp_c = round(
            max(16.0, min(24.0, self.config.baseline_temp_c + diurnal + self._temp_noise)),
            1,
        )

        # 7. Flow (L/min, 1 dp): nominal [8..18] + breach transient, or 0.0 during outage
        supply_cut = any(item.is_active(t) for item in self._interruptions)
        if supply_cut:
            flow_lpm = 0.0
            active_labels.append("supply_interruption")
        else:
            raw_flow = self.config.baseline_flow_lpm + self._flow_drift + flow_transient
            flow_lpm = round(max(1.0, min(24.0, raw_flow if flow_transient != 0.0 else max(8.0, min(18.0, raw_flow)))), 1)

        # Apply any live interactive offsets/overrides with smooth AR(1) rolling curves
        if self._sensor_offsets or self._sensor_overrides:
            computed = {
                "ph": ph,
                "turbidity_ntu": turbidity_ntu,
                "tds_ppm": tds_ppm,
                "water_temp_c": water_temp_c,
                "flow_lpm": flow_lpm,
            }
            rho = 0.88
            ar_innovation_scale = math.sqrt(1.0 - rho * rho)
            for key, (min_std, rel_std, jitter_ratio, lo, hi, dec, zero_exact) in self._MANUAL_SPECS.items():
                val = computed[key]
                target = self._sensor_overrides.get(key)
                if target is not None:
                    if zero_exact and target <= 0.0:
                        val = 0.0
                    else:
                        wave_std = max(min_std, abs(target) * rel_std)
                        prev_wave = self._manual_wave.get(key, 0.0)
                        wave = self._ar1_step(prev_wave, rho, wave_std * ar_innovation_scale, self.rng)
                        # Softly bound wander to +-2.2*wave_std so values stay naturally centered
                        wave = max(-2.2 * wave_std, min(2.2 * wave_std, wave))
                        self._manual_wave[key] = wave
                        val = target + wave + self.rng.gauss(0.0, wave_std * jitter_ratio)
                val += self._sensor_offsets.get(key, 0.0)
                min_clamp = 0.1 if (target is not None and zero_exact and target > 0.0 and lo == 0.0) else lo
                computed[key] = round(max(min_clamp, min(hi, val)), dec)
            ph, turbidity_ntu, tds_ppm, water_temp_c, flow_lpm = (
                computed["ph"],
                computed["turbidity_ntu"],
                computed["tds_ppm"],
                computed["water_temp_c"],
                computed["flow_lpm"],
            )
            active_labels.append("manual_adjust")

        values: Dict[str, float] = {
            "ph": ph,
            "turbidity_ntu": turbidity_ntu,
            "tds_ppm": tds_ppm,
            "water_temp_c": water_temp_c,
            "flow_lpm": flow_lpm,
            "latitude": self.config.latitude,
            "longitude": self.config.longitude,
            "rssi": float(rssi_dbm),
            "buffer_depth": float(buffer_depth),
        }

        return TelemetrySample(
            node_id=self.config.node_id,
            ts_ms=wall_ms,
            sim_time_s=t,
            values=values,
            events=sorted(set(active_labels)),
        )
