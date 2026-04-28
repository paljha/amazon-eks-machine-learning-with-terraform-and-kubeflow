"""Triage Agent: multi-turn Claude reasoning with tool use.

Claude receives the appointment, then iteratively calls tools to gather
more context before making a triage decision:
  - query_repair_history — lot-wide repair patterns for a serial prefix
  - check_parts_across_regions — component inventory across all stores
  - lookup_engineering_bulletins — known defects for a component + model
"""
from __future__ import annotations

import json
import logging
import os
import re
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import boto3

from shared.redis_client import (
    get_redis, consume_appointment, publish_triage_result,
    get_diagnostics, get_repairs, get_parts, get_lot_stats,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s [triage] %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

MODEL_ID = os.environ.get("BEDROCK_MODEL_ID", "us.anthropic.claude-haiku-4-5-20251001-v1:0")
AWS_REGION = os.environ.get("AWS_REGION", "us-east-1")
MAX_TOOL_ROUNDS = 5

STORES = ["SFO-Union-Square", "NYC-Fifth-Ave", "CHI-Michigan-Ave",
          "LAX-Grove", "LDN-Regent-St", "TYO-Omotesando", "SYD-CBD"]

ENGINEERING_BULLETINS = {
    ("haptic-engine", "Handset Pro 15"): {
        "bulletin_id": "EB-2024-0847",
        "status": "under_investigation",
        "title": "Haptic Engine Early Failure in Handset Pro 15 (Lot J7Q)",
        "summary": "Engineering is investigating recurring haptic engine failures in devices from manufacturing lot J7Q. Preliminary analysis suggests a supplier defect in the haptic actuator mounting bracket. Affected devices should be routed to depot repair. Do NOT attempt in-store component replacement — failure recurs within 14 days.",
        "affected_lots": ["J7Q"],
        "recommended_action": "depot-repair",
    },
}

TOOLS = [
    {
        "name": "query_repair_history",
        "description": "Query lot-wide repair history for all devices sharing a serial prefix (manufacturing lot). Returns device count, recurring failure count, and symptom breakdown across the lot. Use this when you want to understand if a failure pattern is isolated to one device or systemic across a batch.",
        "input_schema": {
            "type": "object",
            "properties": {
                "serial_prefix": {
                    "type": "string",
                    "description": "The 3-character serial prefix (manufacturing lot identifier), e.g. 'J7Q'"
                }
            },
            "required": ["serial_prefix"]
        }
    },
    {
        "name": "check_parts_across_regions",
        "description": "Check inventory for a specific component across all retail store regions. Returns stock levels, restock timelines, and recommended service paths per location. Use this when local parts may be unavailable and you need to find alternative service paths.",
        "input_schema": {
            "type": "object",
            "properties": {
                "component": {
                    "type": "string",
                    "description": "The component type to check, e.g. 'haptic-engine', 'battery', 'display'"
                }
            },
            "required": ["component"]
        }
    },
    {
        "name": "lookup_engineering_bulletins",
        "description": "Look up active engineering bulletins for a specific component and device model. Returns known defects, investigation status, affected lots, and recommended handling. Use this to check if a failure pattern is already known to engineering before recommending a service path.",
        "input_schema": {
            "type": "object",
            "properties": {
                "component": {
                    "type": "string",
                    "description": "The component type, e.g. 'haptic-engine'"
                },
                "device_model": {
                    "type": "string",
                    "description": "The device model name, e.g. 'Handset Pro 15'"
                }
            },
            "required": ["component", "device_model"]
        }
    }
]

SYSTEM_PROMPT = """You are an expert Genius Bar Triage Agent. For each appointment, you receive initial device data and have access to tools to gather more context.

IMPORTANT: Before making your final decision, you MUST use your tools to investigate:
1. Call query_repair_history to check if this lot has systemic issues
2. If you suspect a component failure, call lookup_engineering_bulletins to check for known defects
3. If parts seem scarce locally, call check_parts_across_regions

After gathering context via tools, provide your final triage decision as a tool-free response with valid JSON:
{
  "chain_of_thought": "Your step-by-step reasoning including what you learned from each tool call",
  "issue_category": "e.g. haptic-engine-failure, battery-degradation",
  "likely_component": "e.g. haptic-engine, battery, display, null if software",
  "repair_complexity": "simple|moderate|complex|critical",
  "recommended_service_path": "in-store-same-day|in-store-scheduled|depot-repair|express-replacement|software-only",
  "estimated_turnaround_hours": <number>,
  "escalation_level": "standard|senior|specialist",
  "escalation_reason": "reason string or null",
  "confidence": <0.0 to 1.0>
}"""


def execute_tool(r, tool_name: str, tool_input: dict) -> str:
    if tool_name == "query_repair_history":
        prefix = tool_input.get("serial_prefix", "")
        stats = get_lot_stats(r, prefix, window_seconds=600)
        all_repairs = []
        for key in r.keys(f"device:repairs:{prefix}*"):
            serial = key.split(":")[-1]
            for repair_json in r.lrange(key, 0, -1):
                all_repairs.append(json.loads(repair_json))
        recurring = [rp for rp in all_repairs if rp.get("outcome") == "recurring"]
        return json.dumps({
            "serial_prefix": prefix,
            "unique_devices_in_window": stats["device_count"],
            "recurring_failure_count": stats["recurring_count"],
            "symptoms": stats["symptoms"],
            "total_repairs_on_file": len(all_repairs),
            "recurring_repairs": len(recurring),
            "sample_recurring": recurring[:3],
        }, indent=2)

    elif tool_name == "check_parts_across_regions":
        component = tool_input.get("component", "")
        results = {}
        for store in STORES:
            parts = get_parts(r, store, component)
            if parts:
                results[store] = {
                    "units_on_hand": parts.get("units_on_hand"),
                    "estimated_restock_days": parts.get("estimated_restock_days"),
                    "recommended_service_path": parts.get("recommended_service_path"),
                    "available_slots": parts.get("available_slots"),
                }
            else:
                results[store] = {"units_on_hand": "unknown", "status": "no data"}
        total_stock = sum(v.get("units_on_hand", 0) for v in results.values() if isinstance(v.get("units_on_hand"), int))
        return json.dumps({
            "component": component,
            "total_stock_across_regions": total_stock,
            "regions": results,
        }, indent=2)

    elif tool_name == "lookup_engineering_bulletins":
        component = tool_input.get("component", "")
        model = tool_input.get("device_model", "")
        bulletin = ENGINEERING_BULLETINS.get((component, model))
        if bulletin:
            return json.dumps({"found": True, **bulletin}, indent=2)
        return json.dumps({
            "found": False,
            "message": f"No active engineering bulletins for {component} on {model}. This may be a new failure pattern not yet reported to engineering."
        }, indent=2)

    return json.dumps({"error": f"Unknown tool: {tool_name}"})


def build_initial_prompt(appointment: dict, diagnostics: dict | None, repairs: list[dict], parts: dict | None) -> str:
    diag_text = json.dumps(diagnostics, indent=2) if diagnostics else "No diagnostics available for this device."
    repairs_text = json.dumps(repairs[-5:], indent=2) if repairs else "No prior repair history."
    parts_text = json.dumps(parts, indent=2) if parts else "Parts availability data unavailable for this store."

    return f"""## New Appointment Requiring Triage

- Appointment ID: {appointment.get('appointment_id')}
- Store: {appointment.get('store')}
- Device: {appointment.get('device_model')} (Serial: {appointment.get('serial_number')}, Lot: {appointment.get('serial_prefix')})
- Type: {appointment.get('appointment_type')}
- Symptom: {appointment.get('symptom_description')}
- Customer says: "{appointment.get('customer_description')}"
- Warranty: {appointment.get('warranty_status')}
- Scheduled: {appointment.get('slot_time')}

## Device Diagnostics
{diag_text}

## This Device's Repair History ({len(repairs)} records)
{repairs_text}

## Local Parts & Scheduling
{parts_text}

Use your tools to investigate this case thoroughly, then provide your triage decision."""


def call_bedrock_with_tools(bedrock, r, appointment: dict, diagnostics: dict | None, repairs: list[dict], parts: dict | None) -> dict:
    prompt = build_initial_prompt(appointment, diagnostics, repairs, parts)
    messages = [{"role": "user", "content": prompt}]
    tool_calls_log = []

    for round_num in range(MAX_TOOL_ROUNDS):
        response = bedrock.invoke_model(
            modelId=MODEL_ID,
            contentType="application/json",
            accept="application/json",
            body=json.dumps({
                "anthropic_version": "bedrock-2023-05-31",
                "max_tokens": 2048,
                "system": SYSTEM_PROMPT,
                "tools": TOOLS,
                "messages": messages,
            }),
        )
        body = json.loads(response["body"].read())
        stop_reason = body.get("stop_reason")
        content_blocks = body.get("content", [])

        messages.append({"role": "assistant", "content": content_blocks})

        if stop_reason == "tool_use":
            tool_results = []
            for block in content_blocks:
                if block.get("type") == "tool_use":
                    tool_name = block["name"]
                    tool_input = block["input"]
                    tool_id = block["id"]

                    logger.info(
                        "  Tool call [round %d]: %s(%s)",
                        round_num + 1, tool_name, json.dumps(tool_input),
                    )

                    result_str = execute_tool(r, tool_name, tool_input)
                    tool_calls_log.append({
                        "round": round_num + 1,
                        "tool": tool_name,
                        "input": tool_input,
                        "result_preview": result_str[:200],
                    })

                    tool_results.append({
                        "type": "tool_result",
                        "tool_use_id": tool_id,
                        "content": result_str,
                    })

            messages.append({"role": "user", "content": tool_results})

        elif stop_reason == "end_turn":
            for block in content_blocks:
                if block.get("type") == "text":
                    result = extract_json(block["text"])
                    result["tool_calls"] = tool_calls_log
                    result["tool_rounds"] = round_num + 1
                    return result
            break
        else:
            break

    return {
        "chain_of_thought": "Tool use loop completed without final answer",
        "issue_category": "unknown", "repair_complexity": "moderate",
        "recommended_service_path": "in-store-scheduled",
        "estimated_turnaround_hours": 24, "escalation_level": "senior",
        "escalation_reason": "Inconclusive tool-use session",
        "likely_component": None, "confidence": 0.3,
        "tool_calls": tool_calls_log, "tool_rounds": MAX_TOOL_ROUNDS,
    }


def extract_json(text: str) -> dict:
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        pass
    match = re.search(r"```(?:json)?\s*(\{.*?\})\s*```", text, re.DOTALL)
    if match:
        return json.loads(match.group(1))
    match = re.search(r"\{[^{}]*\"chain_of_thought\"[^}]*\}", text, re.DOTALL)
    if match:
        return json.loads(match.group(0))
    return {
        "chain_of_thought": text,
        "issue_category": "unknown", "repair_complexity": "moderate",
        "recommended_service_path": "in-store-scheduled",
        "estimated_turnaround_hours": 24, "escalation_level": "senior",
        "escalation_reason": "Unable to parse response",
        "likely_component": None, "confidence": 0.3,
    }


def rule_based_fallback(appointment: dict, diagnostics: dict | None, repairs: list[dict]) -> dict:
    symptom = appointment.get("symptom_description", "")
    has_recurring = any(r.get("outcome") == "recurring" for r in repairs)
    has_flagged = bool(diagnostics and diagnostics.get("flagged_components"))

    if has_recurring and has_flagged:
        complexity, path, escalation, hours = "complex", "depot-repair", "specialist", 72
    elif has_recurring or has_flagged:
        complexity, path, escalation, hours = "moderate", "in-store-scheduled", "senior", 24
    elif appointment.get("appointment_type") == "software":
        complexity, path, escalation, hours = "simple", "software-only", "standard", 1
    else:
        complexity, path, escalation, hours = "moderate", "in-store-same-day", "standard", 2

    return {
        "chain_of_thought": f"Rule-based fallback: symptom={symptom}, recurring={has_recurring}, flagged={has_flagged}",
        "issue_category": symptom or "unknown",
        "likely_component": (diagnostics.get("flagged_components", [None])[0] if diagnostics else None),
        "repair_complexity": complexity,
        "recommended_service_path": path,
        "estimated_turnaround_hours": hours,
        "escalation_level": escalation,
        "escalation_reason": "Recurring failure" if has_recurring else None,
        "confidence": 0.5,
        "tool_calls": [], "tool_rounds": 0,
    }


SYMPTOM_COMPONENT_MAP = {
    "haptic-not-working": "haptic-engine",
    "battery-drain": "battery",
    "display-flicker": "display",
    "camera-failure": "camera-module",
    "wifi-drops": "wifi-chip",
    "speaker-distortion": "speaker-assembly",
    "face-id-failure": "face-id-module",
    "touchscreen-unresponsive": "touch-controller",
    "bluetooth-dropout": "wifi-chip",
}


def main():
    logger.info("Triage Agent starting — model=%s (multi-turn tool use, max %d rounds)", MODEL_ID, MAX_TOOL_ROUNDS)
    r = get_redis()
    r.ping()
    logger.info("Redis connected")

    bedrock = boto3.client("bedrock-runtime", region_name=AWS_REGION)
    processed = 0

    while True:
        appointment = consume_appointment(r, timeout=5)
        if not appointment:
            continue

        serial = appointment.get("serial_number", "")
        store = appointment.get("store", "")
        symptom = appointment.get("symptom_description", "")

        diagnostics = get_diagnostics(r, serial)
        repairs = get_repairs(r, serial)
        component_guess = SYMPTOM_COMPONENT_MAP.get(symptom)
        parts = get_parts(r, store, component_guess) if component_guess else None

        try:
            result = call_bedrock_with_tools(bedrock, r, appointment, diagnostics, repairs, parts)
        except Exception:
            logger.warning("Bedrock failed for %s — using fallback", appointment.get("appointment_id"), exc_info=True)
            result = rule_based_fallback(appointment, diagnostics, repairs)

        triage_output = {
            "appointment_id": appointment.get("appointment_id"),
            "timestamp": time.time(),
            "appointment": appointment,
            "diagnostics_available": diagnostics is not None,
            "prior_repairs": len(repairs),
            "parts_available": parts is not None,
            "tool_calls": result.get("tool_calls", []),
            "tool_rounds": result.get("tool_rounds", 0),
            **{k: v for k, v in result.items() if k not in ("tool_calls", "tool_rounds")},
        }

        publish_triage_result(r, triage_output)
        processed += 1

        tools_used = [tc["tool"] for tc in result.get("tool_calls", [])]
        logger.info(
            "Triaged %s: %s → %s (escalation=%s, turnaround=%.0fh, confidence=%.0f%%, tools=%s rounds=%d)",
            appointment.get("appointment_id"),
            result.get("issue_category"),
            result.get("recommended_service_path"),
            result.get("escalation_level"),
            result.get("estimated_turnaround_hours", 0),
            result.get("confidence", 0) * 100,
            tools_used or "none",
            result.get("tool_rounds", 0),
        )


if __name__ == "__main__":
    main()
