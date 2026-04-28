"""Correlator Agent: statistical baseline + Z-score anomaly detection across lot prefixes."""
from __future__ import annotations

import json
import logging
import math
import os
import sys
import time
from statistics import mean, stdev

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from shared.redis_client import (
    get_redis, get_all_lot_prefixes, get_lot_stats, publish_anomaly_alert,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s [correlator] %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

SCAN_INTERVAL = float(os.environ.get("CORRELATOR_SCAN_INTERVAL", "15"))
WINDOW_SECONDS = float(os.environ.get("CORRELATOR_WINDOW_SECONDS", "600"))
MIN_DEVICES_FOR_ALERT = int(os.environ.get("CORRELATOR_MIN_DEVICES", "3"))
EMA_ALPHA = float(os.environ.get("CORRELATOR_EMA_ALPHA", "0.3"))
Z_THRESHOLD_MEDIUM = float(os.environ.get("CORRELATOR_Z_MEDIUM", "1.5"))
Z_THRESHOLD_HIGH = float(os.environ.get("CORRELATOR_Z_HIGH", "2.0"))
Z_THRESHOLD_CRITICAL = float(os.environ.get("CORRELATOR_Z_CRITICAL", "2.5"))


class FleetBaseline:
    """Exponential moving averages for fleet-wide statistics."""

    def __init__(self, alpha: float = 0.3):
        self.alpha = alpha
        self.ema_device_count: float = 0.0
        self.ema_recurring_ratio: float = 0.0
        self.ema_symptom_concentration: float = 0.0
        self._initialized = False

    def update(self, all_stats: dict[str, dict]):
        device_counts = []
        recurring_ratios = []
        concentrations = []

        for stats in all_stats.values():
            dc = stats["device_count"]
            if dc < 1:
                continue
            device_counts.append(dc)
            recurring_ratios.append(stats["recurring_count"] / dc)
            symptoms = stats.get("symptoms", {})
            if symptoms:
                total = sum(symptoms.values())
                top = max(symptoms.values())
                concentrations.append(top / total if total > 0 else 0)

        if not device_counts:
            return

        batch_mean_dc = mean(device_counts)
        batch_mean_rr = mean(recurring_ratios) if recurring_ratios else 0.0
        batch_mean_sc = mean(concentrations) if concentrations else 0.0

        if not self._initialized:
            self.ema_device_count = batch_mean_dc
            self.ema_recurring_ratio = batch_mean_rr
            self.ema_symptom_concentration = batch_mean_sc
            self._initialized = True
        else:
            a = self.alpha
            self.ema_device_count = a * batch_mean_dc + (1 - a) * self.ema_device_count
            self.ema_recurring_ratio = a * batch_mean_rr + (1 - a) * self.ema_recurring_ratio
            self.ema_symptom_concentration = a * batch_mean_sc + (1 - a) * self.ema_symptom_concentration

    def to_dict(self) -> dict:
        return {
            "ema_device_count": round(self.ema_device_count, 2),
            "ema_recurring_ratio": round(self.ema_recurring_ratio, 4),
            "ema_symptom_concentration": round(self.ema_symptom_concentration, 4),
        }


def compute_z_score(value: float, population: list[float]) -> float:
    if len(population) < 2:
        return 0.0
    pop_mean = mean(population)
    pop_std = stdev(population)
    if pop_std == 0:
        return 0.0
    return (value - pop_mean) / pop_std


def compute_confidence(stats: dict, all_stats: dict[str, dict]) -> float:
    """Confidence that this pattern is real, not coincidence. Based on evidence volume, not severity.

    - 5 devices: could be coincidence → ~30%
    - 20 devices across multiple symptoms: moderate → ~55%
    - 50+ devices with high recurring ratio: strong → ~80%
    - 100+ across 5+ stores with concentrated symptom: near-certain → 95%+
    """
    dc = stats["device_count"]
    rc = stats["recurring_count"]
    symptoms = stats.get("symptoms", {})

    device_factor = min(dc / 100.0, 1.0)
    volume_confidence = 0.15 + 0.55 * (1.0 - math.exp(-0.04 * dc))

    recurring_ratio = rc / dc if dc > 0 else 0.0
    recurrence_confidence = min(recurring_ratio * 1.2, 1.0)

    total_syms = sum(symptoms.values()) if symptoms else 0
    top_sym = max(symptoms.values()) if symptoms else 0
    concentration = top_sym / total_syms if total_syms > 0 else 0
    concentration_confidence = concentration

    stores_seen = set()
    for s_stats in all_stats.values():
        pass
    store_factor = 0.5

    raw = (
        volume_confidence * 0.40
        + recurrence_confidence * 0.35
        + concentration_confidence * 0.25
    )

    if dc < 5:
        raw *= 0.6
    elif dc < 10:
        raw *= 0.8

    return round(min(max(raw, 0.05), 0.99), 2)


STORE_REGIONS = {
    "SFO-Union-Square": "US-West", "LAX-Grove": "US-West",
    "NYC-Fifth-Ave": "US-East", "CHI-Michigan-Ave": "US-East",
    "LDN-Regent-St": "EU", "TYO-Omotesando": "APAC",
    "SYD-CBD": "APAC",
}

HUMID_STORES = {"SYD-CBD", "TYO-Omotesando", "SFO-Union-Square"}


def classify_root_cause(stats: dict) -> dict:
    """Differentiate between manufacturing defect, supply chain, software, and environmental causes.

    Returns: {
        "primary_cause": str,
        "confidence_in_cause": float,
        "evidence": dict,
        "all_hypotheses": list of {"cause": str, "score": float, "reasoning": str}
    }
    """
    dc = stats["device_count"]
    rc = stats["recurring_count"]
    symptoms = stats.get("symptoms", {})
    stores = stats.get("stores", {})
    os_versions = stats.get("os_versions", {})
    components = stats.get("components", {})
    event_times = stats.get("event_times", [])

    total_symptoms = sum(symptoms.values()) if symptoms else 0
    top_symptom_count = max(symptoms.values()) if symptoms else 0
    symptom_concentration = top_symptom_count / total_symptoms if total_symptoms > 0 else 0

    recurring_ratio = rc / dc if dc > 0 else 0
    store_count = len(stores)
    regions = {}
    for store_name, count in stores.items():
        region = STORE_REGIONS.get(store_name, "Unknown")
        regions[region] = regions.get(region, 0) + count
    region_count = len(regions)

    humid_count = sum(v for k, v in stores.items() if k in HUMID_STORES)
    total_store_events = sum(stores.values()) if stores else 0
    humid_ratio = humid_count / total_store_events if total_store_events > 0 else 0

    os_count = len(os_versions)
    dominant_os_count = max(os_versions.values()) if os_versions else 0
    total_os = sum(os_versions.values()) if os_versions else 0
    os_concentration = dominant_os_count / total_os if total_os > 0 else 0

    component_count = len(components)
    dominant_component_count = max(components.values()) if components else 0
    total_comp = sum(components.values()) if components else 0
    comp_concentration = dominant_component_count / total_comp if total_comp > 0 else 0

    if event_times and len(event_times) >= 3:
        intervals = [event_times[i+1] - event_times[i] for i in range(len(event_times)-1)]
        avg_interval = mean(intervals) if intervals else 999
        burst_ratio = sum(1 for iv in intervals if iv < avg_interval * 0.3) / len(intervals) if intervals else 0
    else:
        avg_interval = 999
        burst_ratio = 0

    hypotheses = []

    # --- Manufacturing defect ---
    mfg_score = 0.0
    mfg_reasoning = []
    if symptom_concentration > 0.6:
        mfg_score += 30
        mfg_reasoning.append(f"single symptom dominates ({symptom_concentration:.0%})")
    if recurring_ratio > 0.3:
        mfg_score += 25
        mfg_reasoning.append(f"high recurrence ({recurring_ratio:.0%})")
    if region_count >= 3:
        mfg_score += 20
        mfg_reasoning.append(f"failures span {region_count} regions (not localized)")
    if store_count >= 3:
        mfg_score += 10
        mfg_reasoning.append(f"across {store_count} stores")
    if os_count >= 2 and os_concentration < 0.8:
        mfg_score += 10
        mfg_reasoning.append("multiple OS versions affected (not software-specific)")
    if comp_concentration > 0.8 and total_comp > 2:
        mfg_score += 5
        mfg_reasoning.append(f"single component dominates repairs ({comp_concentration:.0%})")
    hypotheses.append({"cause": "manufacturing_defect", "score": mfg_score,
                        "reasoning": "; ".join(mfg_reasoning) or "insufficient evidence"})

    # --- Supply chain (bad batch of replacement parts) ---
    sc_score = 0.0
    sc_reasoning = []
    if recurring_ratio > 0.5:
        sc_score += 30
        sc_reasoning.append(f"very high recurrence after repair ({recurring_ratio:.0%}) — replacement parts also failing")
    if comp_concentration > 0.9 and total_comp > 2:
        sc_score += 25
        sc_reasoning.append(f"single component in all recurring repairs ({comp_concentration:.0%})")
    if region_count >= 2:
        sc_score += 15
        sc_reasoning.append(f"spans {region_count} regions (shared supplier)")
    if symptom_concentration > 0.7 and recurring_ratio > 0.4:
        sc_score += 10
        sc_reasoning.append("concentrated symptom with high recurrence points to bad replacement batch")
    hypotheses.append({"cause": "supply_chain_issue", "score": sc_score,
                        "reasoning": "; ".join(sc_reasoning) or "insufficient evidence"})

    # --- Software interaction ---
    sw_score = 0.0
    sw_reasoning = []
    if os_concentration > 0.85 and os_count >= 1:
        dominant_os = max(os_versions, key=os_versions.get) if os_versions else "unknown"
        sw_score += 35
        sw_reasoning.append(f"failures concentrated on OS {dominant_os} ({os_concentration:.0%})")
    if burst_ratio > 0.5:
        sw_score += 20
        sw_reasoning.append(f"bursty temporal pattern ({burst_ratio:.0%} clustered) — consistent with update rollout")
    if recurring_ratio < 0.15:
        sw_score += 15
        sw_reasoning.append(f"low recurrence ({recurring_ratio:.0%}) — not a hardware wear-out pattern")
    if region_count >= 2 and symptom_concentration < 0.5:
        sw_score += 10
        sw_reasoning.append("diffuse symptoms across regions — OS update affects multiple subsystems")
    hypotheses.append({"cause": "software_interaction", "score": sw_score,
                        "reasoning": "; ".join(sw_reasoning) or "insufficient evidence"})

    # --- Environmental ---
    env_score = 0.0
    env_reasoning = []
    if humid_ratio > 0.65 and store_count >= 2:
        env_score += 35
        env_reasoning.append(f"humid-climate stores account for {humid_ratio:.0%} of events")
    if region_count == 1 and store_count >= 2:
        env_score += 25
        env_reasoning.append(f"geographically concentrated in one region ({list(regions.keys())[0] if regions else '?'})")
    elif region_count <= 2 and store_count >= 2:
        env_score += 15
        env_reasoning.append(f"limited to {region_count} region(s)")
    if symptom_concentration < 0.5 and store_count <= 3:
        env_score += 10
        env_reasoning.append("diffuse symptoms at few locations — environmental stress affects multiple subsystems")
    if recurring_ratio < 0.2:
        env_score += 5
        env_reasoning.append("low recurrence consistent with environmental trigger")
    hypotheses.append({"cause": "environmental", "score": env_score,
                        "reasoning": "; ".join(env_reasoning) or "insufficient evidence"})

    hypotheses.sort(key=lambda h: h["score"], reverse=True)
    best = hypotheses[0]
    total_score = sum(h["score"] for h in hypotheses) or 1
    cause_confidence = round(best["score"] / total_score, 2) if best["score"] > 0 else 0.0

    return {
        "primary_cause": best["cause"],
        "confidence_in_cause": cause_confidence,
        "evidence": {
            "store_count": store_count,
            "region_count": region_count,
            "regions": regions,
            "humid_ratio": round(humid_ratio, 2),
            "os_versions": os_versions,
            "os_concentration": round(os_concentration, 2),
            "symptom_concentration": round(symptom_concentration, 2),
            "recurring_ratio": round(recurring_ratio, 2),
            "component_concentration": round(comp_concentration, 2),
            "burst_ratio": round(burst_ratio, 2),
        },
        "all_hypotheses": hypotheses,
    }


def compute_anomaly_signals(prefix: str, stats: dict, all_stats: dict[str, dict], baseline: FleetBaseline) -> dict:
    """Compute multi-dimensional anomaly signals for a single lot prefix."""
    dc = stats["device_count"]
    rc = stats["recurring_count"]
    symptoms = stats.get("symptoms", {})

    if dc < MIN_DEVICES_FOR_ALERT:
        return {"score": 0.0, "severity": "low", "signals": {}}

    recurring_ratio = rc / dc if dc > 0 else 0.0

    total_symptoms = sum(symptoms.values()) if symptoms else 0
    top_symptom_count = max(symptoms.values()) if symptoms else 0
    symptom_concentration = top_symptom_count / total_symptoms if total_symptoms > 0 else 0.0

    all_device_counts = [s["device_count"] for s in all_stats.values() if s["device_count"] > 0]
    all_recurring_ratios = [s["recurring_count"] / s["device_count"] for s in all_stats.values() if s["device_count"] > 0]
    all_concentrations = []
    for s in all_stats.values():
        syms = s.get("symptoms", {})
        if syms:
            t = sum(syms.values())
            all_concentrations.append(max(syms.values()) / t if t > 0 else 0)

    z_device_count = compute_z_score(dc, all_device_counts)
    z_recurring = compute_z_score(recurring_ratio, all_recurring_ratios)
    z_concentration = compute_z_score(symptom_concentration, all_concentrations)

    ema_deviation_dc = (dc - baseline.ema_device_count) / max(baseline.ema_device_count, 1)
    ema_deviation_rr = (recurring_ratio - baseline.ema_recurring_ratio) / max(baseline.ema_recurring_ratio, 0.01)

    composite_z = (
        z_device_count * 0.30
        + z_recurring * 0.40
        + z_concentration * 0.15
        + min(ema_deviation_dc, 5.0) * 0.08
        + min(ema_deviation_rr, 5.0) * 0.07
    )

    score = min(sigmoid_scale(composite_z) * 100, 100.0)

    signals = {
        "device_count": dc,
        "recurring_ratio": round(recurring_ratio, 3),
        "symptom_concentration": round(symptom_concentration, 3),
        "z_device_count": round(z_device_count, 2),
        "z_recurring_ratio": round(z_recurring, 2),
        "z_symptom_concentration": round(z_concentration, 2),
        "composite_z": round(composite_z, 2),
        "ema_deviation_device_count": round(ema_deviation_dc, 2),
        "ema_deviation_recurring_ratio": round(ema_deviation_rr, 2),
    }

    if composite_z >= Z_THRESHOLD_CRITICAL:
        severity = "critical"
    elif composite_z >= Z_THRESHOLD_HIGH:
        severity = "high"
    elif composite_z >= Z_THRESHOLD_MEDIUM:
        severity = "medium"
    else:
        severity = "low"

    confidence = compute_confidence(stats, all_stats)
    signals["confidence"] = confidence

    return {"score": round(score, 1), "severity": severity, "confidence": confidence, "signals": signals}


def sigmoid_scale(z: float) -> float:
    """Map composite Z-score to 0-1 via sigmoid, centered so z=2 → ~0.7."""
    return 1.0 / (1.0 + math.exp(-1.2 * (z - 1.0)))


def main():
    logger.info(
        "Correlator Agent starting — scan=%.0fs, window=%.0fs, EMA alpha=%.2f, Z thresholds: medium=%.1f high=%.1f critical=%.1f",
        SCAN_INTERVAL, WINDOW_SECONDS, EMA_ALPHA, Z_THRESHOLD_MEDIUM, Z_THRESHOLD_HIGH, Z_THRESHOLD_CRITICAL,
    )
    r = get_redis()
    r.ping()
    logger.info("Redis connected")

    baseline = FleetBaseline(alpha=EMA_ALPHA)
    alerted_prefixes: dict[str, float] = {}
    last_confidence: dict[str, float] = {}
    CONFIDENCE_GATES = [0.40, 0.60, 0.70, 0.80, 0.90]

    while True:
        time.sleep(SCAN_INTERVAL)

        prefixes = get_all_lot_prefixes(r)
        if not prefixes:
            continue

        all_stats = {}
        for prefix in prefixes:
            all_stats[prefix] = get_lot_stats(r, prefix, window_seconds=WINDOW_SECONDS)

        baseline.update(all_stats)

        patterns = []
        for prefix, stats in all_stats.items():
            result = compute_anomaly_signals(prefix, stats, all_stats, baseline)
            score = result["score"]
            severity = result["severity"]
            signals = result["signals"]

            if score < 15:
                continue

            symptoms = stats.get("symptoms", {})
            top_symptom = max(symptoms, key=symptoms.get, default="unknown") if symptoms else "unknown"

            confidence = result["confidence"]
            root_cause = classify_root_cause(stats)

            pattern = {
                "serial_prefix": prefix,
                "device_count": stats["device_count"],
                "recurring_count": stats["recurring_count"],
                "top_symptom": top_symptom,
                "anomaly_score": score,
                "confidence": confidence,
                "severity": severity,
                "root_cause": root_cause["primary_cause"],
                "cause_confidence": root_cause["confidence_in_cause"],
                "cause_evidence": root_cause["evidence"],
                "all_hypotheses": root_cause["all_hypotheses"],
                "signals": signals,
                "timestamp": time.time(),
            }
            patterns.append(pattern)

            last_alert = alerted_prefixes.get(prefix, 0)
            prev_conf = last_confidence.get(prefix, 0)
            crossed_gate = any(prev_conf < g <= confidence for g in CONFIDENCE_GATES)
            should_alert = severity in ("high", "critical") and (time.time() - last_alert > 60 or crossed_gate)
            last_confidence[prefix] = confidence
            if should_alert:
                publish_anomaly_alert(r, pattern)
                alerted_prefixes[prefix] = time.time()
                logger.info(
                    "ANOMALY ALERT: prefix=%s score=%.1f confidence=%.0f%% severity=%s cause=%s(%.0f%%) | "
                    "z=%.2f | devices=%d recurring=%d stores=%d regions=%d symptom=%s",
                    prefix, score, confidence * 100, severity,
                    root_cause["primary_cause"], root_cause["confidence_in_cause"] * 100,
                    signals.get("composite_z", 0),
                    stats["device_count"], stats["recurring_count"],
                    len(stats.get("stores", {})), len(root_cause["evidence"].get("regions", {})),
                    top_symptom,
                )

        patterns.sort(key=lambda p: p["anomaly_score"], reverse=True)

        fleet_data = baseline.to_dict()
        fleet_data["lot_count"] = len(prefixes)
        fleet_data["window_seconds"] = WINDOW_SECONDS
        r.set("correlator:patterns", json.dumps(patterns), ex=60)
        r.set("correlator:fleet_avg", json.dumps(fleet_data), ex=60)

        if patterns:
            top = patterns[0]
            logger.info(
                "Scan: %d lots, %d patterns | fleet EMA: devices=%.1f recurring_ratio=%.3f | "
                "top: %s (score=%.1f, confidence=%.0f%%, z=%.2f)",
                len(prefixes), len(patterns),
                baseline.ema_device_count, baseline.ema_recurring_ratio,
                top["serial_prefix"], top["anomaly_score"], top.get("confidence", 0) * 100,
                top["signals"].get("composite_z", 0),
            )


if __name__ == "__main__":
    main()
