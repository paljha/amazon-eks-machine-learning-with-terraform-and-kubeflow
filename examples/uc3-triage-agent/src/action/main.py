"""Action Agent: gates escalation actions on both severity AND confidence."""
from __future__ import annotations

import logging
import os
import sys
import time
import uuid

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from shared.redis_client import get_redis, consume_anomaly_alert, publish_action

logging.basicConfig(level=logging.INFO, format="%(asctime)s [action] %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

CONFIDENCE_TICKET = 0.40
CONFIDENCE_PAGE = 0.60
CONFIDENCE_BLOCK = 0.70
CONFIDENCE_DEPOT = 0.80
CONFIDENCE_RECALL = 0.90


def create_ticket(alert: dict) -> dict:
    ticket_id = f"TICKET-{uuid.uuid4().hex[:8].upper()}"
    return {
        "action": "create_ticket",
        "ticket_id": ticket_id,
        "title": f"[{alert['severity'].upper()}] Lot {alert['serial_prefix']} — {alert['top_symptom']} ({alert['device_count']} devices, {alert.get('confidence',0)*100:.0f}% confidence)",
        "priority": "P1" if alert["severity"] == "critical" else "P2",
        "assignee": "hardware-engineering",
        "description": (
            f"Anomaly detected in manufacturing lot {alert['serial_prefix']}. "
            f"{alert['device_count']} unique devices affected with {alert['recurring_count']} recurring failures. "
            f"Primary symptom: {alert['top_symptom']}. "
            f"Anomaly score: {alert['anomaly_score']}/100. Confidence: {alert.get('confidence',0)*100:.0f}%."
        ),
    }


def page_engineer(alert: dict) -> dict:
    return {
        "action": "page_engineer",
        "channel": "#hardware-escalations",
        "oncall_team": "genius-bar-engineering",
        "message": (
            f"URGENT: Lot {alert['serial_prefix']} anomaly score {alert['anomaly_score']}/100 "
            f"(confidence {alert.get('confidence',0)*100:.0f}%). "
            f"{alert['device_count']} devices, {alert['recurring_count']} recurring {alert['top_symptom']} failures. "
            f"Immediate review required."
        ),
    }


def block_scheduling(alert: dict) -> dict:
    return {
        "action": "block_scheduling",
        "serial_prefix": alert["serial_prefix"],
        "reason": f"Automated block: recurring {alert['top_symptom']} — depot repair recommended (confidence {alert.get('confidence',0)*100:.0f}%)",
        "blocked_paths": ["in-store-same-day"],
        "redirect_to": "depot-repair",
    }


def bulk_depot_order(alert: dict) -> dict:
    return {
        "action": "bulk_depot_order",
        "serial_prefix": alert["serial_prefix"],
        "component": alert["top_symptom"].replace("-", " "),
        "quantity": alert["device_count"],
        "priority": "expedited",
    }


def initiate_recall_review(alert: dict) -> dict:
    return {
        "action": "initiate_recall_review",
        "serial_prefix": alert["serial_prefix"],
        "device_model": alert.get("device_model", "unknown"),
        "component": alert["top_symptom"],
        "device_count": alert["device_count"],
        "recurring_count": alert["recurring_count"],
        "confidence": alert.get("confidence", 0),
        "reason": (
            f"Lot {alert['serial_prefix']}: {alert['device_count']} devices with "
            f"{alert['recurring_count']} recurring failures. "
            f"Confidence {alert.get('confidence',0)*100:.0f}% exceeds 90% threshold for recall review."
        ),
        "assignee": "product-safety-team",
        "priority": "P0",
    }


ACTION_GATES = [
    (create_ticket,         CONFIDENCE_TICKET, ["medium", "high", "critical"]),
    (page_engineer,         CONFIDENCE_PAGE,   ["high", "critical"]),
    (block_scheduling,      CONFIDENCE_BLOCK,  ["high", "critical"]),
    (bulk_depot_order,      CONFIDENCE_DEPOT,   ["critical"]),
    (initiate_recall_review, CONFIDENCE_RECALL, ["critical"]),
]


def main():
    logger.info(
        "Action Agent starting — confidence gates: ticket=%.0f%% page=%.0f%% block=%.0f%% depot=%.0f%% recall=%.0f%%",
        CONFIDENCE_TICKET * 100, CONFIDENCE_PAGE * 100, CONFIDENCE_BLOCK * 100,
        CONFIDENCE_DEPOT * 100, CONFIDENCE_RECALL * 100,
    )
    r = get_redis()
    r.ping()
    logger.info("Redis connected")

    while True:
        alert = consume_anomaly_alert(r, timeout=5)
        if not alert:
            continue

        severity = alert.get("severity", "low")
        confidence = alert.get("confidence", 0)
        prefix = alert.get("serial_prefix", "?")

        executed = []
        skipped = []

        for action_fn, min_confidence, allowed_severities in ACTION_GATES:
            action_name = action_fn.__name__

            if severity not in allowed_severities:
                continue

            if confidence < min_confidence:
                skipped.append(f"{action_name}(need {min_confidence*100:.0f}%, have {confidence*100:.0f}%)")
                continue

            action = action_fn(alert)
            action["alert_prefix"] = prefix
            action["alert_severity"] = severity
            action["alert_score"] = alert.get("anomaly_score", 0)
            action["alert_confidence"] = confidence
            action["timestamp"] = time.time()
            action["executed"] = True

            publish_action(r, action)
            executed.append(action_name)

            logger.info(
                "EXECUTED: %s for lot %s (severity=%s, confidence=%.0f%%) — %s",
                action_name, prefix, severity, confidence * 100,
                action.get("ticket_id") or action.get("message", "")[:80] or action.get("reason", "")[:80],
            )

        if skipped:
            logger.info(
                "GATED (insufficient confidence) for lot %s: %s",
                prefix, "; ".join(skipped),
            )


if __name__ == "__main__":
    main()
