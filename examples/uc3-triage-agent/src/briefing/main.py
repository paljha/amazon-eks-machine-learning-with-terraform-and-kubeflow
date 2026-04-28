"""Briefing Agent: consumes triage results, generates structured technician handoff briefs, stores in DynamoDB."""
from __future__ import annotations

import logging
import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from shared.redis_client import get_redis, consume_triage_result
from shared.store import BriefStore

logging.basicConfig(level=logging.INFO, format="%(asctime)s [briefing] %(levelname)s %(message)s")
logger = logging.getLogger(__name__)


def format_turnaround(hours: float) -> str:
    if hours <= 1:
        return "Same visit (~1 hour)"
    elif hours <= 4:
        return f"Same day (~{int(hours)} hours)"
    elif hours <= 24:
        return "Next day pickup"
    elif hours <= 72:
        return f"2-3 business days"
    else:
        return f"5-7 business days (depot)"


def format_diagnostics(triage: dict) -> str:
    if not triage.get("diagnostics_available"):
        return "No device diagnostics on file — manual inspection required"
    appt = triage.get("appointment", {})
    return f"Diagnostics available for {appt.get('serial_number', 'N/A')}"


def format_repairs(triage: dict) -> str:
    count = triage.get("prior_repairs", 0)
    if count == 0:
        return "No prior service history"
    return f"{count} prior repair(s) on record"


def format_parts(triage: dict) -> str:
    if not triage.get("parts_available"):
        return "Parts availability unknown — check inventory system"
    return "Parts status confirmed via scheduling system"


def generate_brief(triage: dict) -> dict:
    appt = triage.get("appointment", {})
    hours = triage.get("estimated_turnaround_hours", 24)

    return {
        "appointment_id": triage.get("appointment_id"),
        "timestamp": time.time(),
        "store": appt.get("store"),
        "slot_time": appt.get("slot_time"),
        "device_model": appt.get("device_model"),
        "serial_number": appt.get("serial_number"),
        "warranty_status": appt.get("warranty_status"),
        "customer_symptom": appt.get("customer_description"),
        "issue_category": triage.get("issue_category"),
        "likely_component": triage.get("likely_component"),
        "repair_complexity": triage.get("repair_complexity"),
        "recommended_service_path": triage.get("recommended_service_path"),
        "estimated_turnaround": format_turnaround(hours),
        "estimated_turnaround_hours": hours,
        "escalation_level": triage.get("escalation_level"),
        "escalation_reason": triage.get("escalation_reason"),
        "prior_repairs_summary": format_repairs(triage),
        "diagnostics_summary": format_diagnostics(triage),
        "parts_status": format_parts(triage),
        "confidence": triage.get("confidence"),
        "chain_of_thought": triage.get("chain_of_thought"),
        "tool_calls": triage.get("tool_calls", []),
        "tool_rounds": triage.get("tool_rounds", 0),
    }


def main():
    logger.info("Briefing Agent starting")
    r = get_redis()
    r.ping()
    logger.info("Redis connected")

    store = BriefStore()
    logger.info("DynamoDB connected")

    processed = 0

    while True:
        triage = consume_triage_result(r, timeout=5)
        if not triage:
            continue

        brief = generate_brief(triage)
        store.put_brief(brief)

        r.set(f"brief:{brief['appointment_id']}", __import__("json").dumps(brief), ex=3600)
        r.lpush("briefs:recent", __import__("json").dumps(brief))
        r.ltrim("briefs:recent", 0, 99)

        processed += 1
        escalation_flag = f" ⚠ ESCALATE→{brief['escalation_level']}" if brief["escalation_level"] != "standard" else ""
        logger.info(
            "Brief generated: %s | %s | %s | %s%s",
            brief["appointment_id"],
            brief["device_model"],
            brief["recommended_service_path"],
            brief["estimated_turnaround"],
            escalation_flag,
        )


if __name__ == "__main__":
    main()
