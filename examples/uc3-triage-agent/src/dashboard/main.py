"""Dashboard Agent: API + WebSocket + UI for monitoring the multi-agent triage system."""
from __future__ import annotations

import asyncio
import json
import logging
import os
import sys
import time
from pathlib import Path

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import re

import boto3
from fastapi import FastAPI, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

import httpx

from shared.redis_client import (
    get_redis, QUEUE_APPOINTMENTS, QUEUE_TRIAGE_RESULTS,
    get_diagnostics, get_repairs, get_parts, get_lot_stats,
)
from shared.store import BriefStore

logging.basicConfig(level=logging.INFO, format="%(asctime)s [dashboard] %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

SIMULATOR_URL = os.environ.get(
    "SIMULATOR_URL",
    "http://techcompany-sim-uc3.techcompany-sim.svc.cluster.local:8003",
)

app = FastAPI(
    title="UC3 Genius Bar Triage — Multi-Agent Dashboard",
    description="Real-time view of the Collector → Triage → Briefing agent pipeline",
    version="4.0.0",
)

store = BriefStore()
r = get_redis()

ws_clients: set[WebSocket] = set()
_publisher_task: asyncio.Task | None = None


async def broadcast(msg: dict):
    data = json.dumps(msg)
    for client in list(ws_clients):
        try:
            await client.send_text(data)
        except Exception:
            ws_clients.discard(client)


async def _redis_subscriber():
    """Polls Redis lists for new briefs, alerts, and actions and broadcasts via WebSocket."""
    import redis as redis_lib
    sub_r = redis_lib.Redis(
        host=os.environ.get("REDIS_ADDR", "redis.techcompany-sim.svc.cluster.local"),
        port=6379, decode_responses=True,
    )
    last_brief_id = ""
    last_alert_id = ""
    last_action_id = ""
    last_patterns = ""

    def _get_newest_id(key: str) -> tuple[str, dict | None]:
        raw = sub_r.lindex(key, 0)
        if not raw:
            return "", None
        item = json.loads(raw)
        return raw, item

    while True:
        try:
            raw, brief = _get_newest_id("briefs:recent")
            if raw and raw != last_brief_id:
                last_brief_id = raw
                if brief:
                    await broadcast({"type": "brief", "data": brief})

            raw, alert = _get_newest_id("alerts:recent")
            if raw and raw != last_alert_id:
                last_alert_id = raw
                if alert:
                    await broadcast({"type": "alert", "data": alert})

            raw, action = _get_newest_id("actions:log")
            if raw and raw != last_action_id:
                last_action_id = raw
                if action:
                    await broadcast({"type": "action", "data": action})

            patterns_raw = sub_r.get("correlator:patterns") or ""
            if patterns_raw and patterns_raw != last_patterns:
                last_patterns = patterns_raw
                fleet_raw = sub_r.get("correlator:fleet_avg") or "{}"
                await broadcast({
                    "type": "patterns",
                    "data": {"patterns": json.loads(patterns_raw), "fleet_avg": json.loads(fleet_raw)},
                })

        except Exception:
            logger.exception("Redis subscriber error")

        await asyncio.sleep(1.0)


@app.on_event("startup")
async def startup():
    global _publisher_task
    _publisher_task = asyncio.create_task(_redis_subscriber())
    logger.info("WebSocket publisher started")


@app.on_event("shutdown")
async def shutdown():
    if _publisher_task:
        _publisher_task.cancel()


@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket):
    await ws.accept()
    ws_clients.add(ws)
    logger.info("WebSocket client connected (%d total)", len(ws_clients))
    try:
        while True:
            await ws.receive_text()
    except WebSocketDisconnect:
        pass
    finally:
        ws_clients.discard(ws)
        logger.info("WebSocket client disconnected (%d remaining)", len(ws_clients))


@app.get("/health")
async def health():
    try:
        r.ping()
        redis_ok = True
    except Exception:
        redis_ok = False
    return {
        "status": "ok" if redis_ok else "degraded",
        "redis_connected": redis_ok,
        "appointment_queue_depth": r.llen(QUEUE_APPOINTMENTS) if redis_ok else -1,
        "triage_queue_depth": r.llen(QUEUE_TRIAGE_RESULTS) if redis_ok else -1,
        "ws_clients": len(ws_clients),
        "server_time": time.time(),
    }


@app.get("/briefs")
async def get_briefs():
    items = r.lrange("briefs:recent", 0, 49)
    return JSONResponse({"count": len(items), "briefs": [json.loads(i) for i in items]})


@app.get("/briefs/{appointment_id}")
async def get_brief(appointment_id: str):
    val = r.get(f"brief:{appointment_id}")
    if val:
        return JSONResponse(json.loads(val))
    return JSONResponse({"error": "Brief not found"}, status_code=404)


@app.get("/briefs/history/all")
async def brief_history():
    briefs = store.get_recent(limit=50)
    return JSONResponse({"source": "dynamodb", "count": len(briefs), "briefs": briefs})


@app.get("/stats")
async def stats():
    items = r.lrange("briefs:recent", 0, 99)
    briefs = [json.loads(i) for i in items]
    escalations = sum(1 for b in briefs if b.get("escalation_level") != "standard")
    paths, complexities = {}, {}
    for b in briefs:
        p = b.get("recommended_service_path", "unknown")
        paths[p] = paths.get(p, 0) + 1
        c = b.get("repair_complexity", "unknown")
        complexities[c] = complexities.get(c, 0) + 1
    return {
        "total_briefs": len(briefs), "escalations": escalations,
        "escalation_rate": f"{escalations/max(len(briefs),1)*100:.0f}%",
        "service_paths": paths, "complexities": complexities,
    }


@app.get("/charts")
async def chart_data():
    items = r.lrange("briefs:recent", 0, 99)
    briefs = [json.loads(i) for i in items]

    escalation_dist = {"specialist": 0, "senior": 0, "standard": 0}
    complexity_dist = {"critical": 0, "complex": 0, "moderate": 0, "simple": 0}
    paths_dist = {}
    store_dist = {}
    component_dist = {}
    confidence_bins = {"90-100": 0, "70-89": 0, "50-69": 0, "30-49": 0, "0-29": 0}
    turnaround_bins = {"<1h": 0, "1-4h": 0, "4-24h": 0, "1-3d": 0, "3d+": 0}
    timeline = []

    for b in briefs:
        esc = b.get("escalation_level", "standard")
        escalation_dist[esc] = escalation_dist.get(esc, 0) + 1

        cmx = b.get("repair_complexity", "moderate")
        complexity_dist[cmx] = complexity_dist.get(cmx, 0) + 1

        path = b.get("recommended_service_path", "unknown")
        paths_dist[path] = paths_dist.get(path, 0) + 1

        store = b.get("store", "unknown")
        store_dist[store] = store_dist.get(store, 0) + 1

        comp = b.get("likely_component")
        if comp:
            component_dist[comp] = component_dist.get(comp, 0) + 1

        conf = (b.get("confidence") or 0) * 100
        if conf >= 90: confidence_bins["90-100"] += 1
        elif conf >= 70: confidence_bins["70-89"] += 1
        elif conf >= 50: confidence_bins["50-69"] += 1
        elif conf >= 30: confidence_bins["30-49"] += 1
        else: confidence_bins["0-29"] += 1

        hours = b.get("estimated_turnaround_hours") or 0
        if hours <= 1: turnaround_bins["<1h"] += 1
        elif hours <= 4: turnaround_bins["1-4h"] += 1
        elif hours <= 24: turnaround_bins["4-24h"] += 1
        elif hours <= 72: turnaround_bins["1-3d"] += 1
        else: turnaround_bins["3d+"] += 1

        if b.get("timestamp"):
            timeline.append({
                "t": b["timestamp"],
                "esc": esc,
                "path": path,
                "conf": round((b.get("confidence") or 0) * 100),
            })

    timeline.sort(key=lambda x: x["t"])

    return {
        "escalation_dist": escalation_dist,
        "complexity_dist": complexity_dist,
        "paths_dist": paths_dist,
        "store_dist": store_dist,
        "component_dist": component_dist,
        "confidence_bins": confidence_bins,
        "turnaround_bins": turnaround_bins,
        "timeline": timeline[-50:],
    }


@app.get("/anomaly")
async def anomaly_status():
    try:
        async with httpx.AsyncClient(timeout=5.0) as client:
            resp = await client.get(f"{SIMULATOR_URL}/anomaly/status")
            return resp.json()
    except Exception:
        return {"error": "Simulator unreachable"}


@app.get("/patterns")
async def correlator_patterns():
    raw = r.get("correlator:patterns")
    patterns = json.loads(raw) if raw else []
    fleet_raw = r.get("correlator:fleet_avg")
    fleet_avg = json.loads(fleet_raw) if fleet_raw else {}
    return {"patterns": patterns, "fleet_avg": fleet_avg}


@app.get("/alerts")
async def recent_alerts():
    items = r.lrange("alerts:recent", 0, 49)
    return {"count": len(items), "alerts": [json.loads(i) for i in items]}


@app.get("/actions")
async def action_log():
    items = r.lrange("actions:log", 0, 99)
    return {"count": len(items), "actions": [json.loads(i) for i in items]}


@app.api_route("/sim/{path:path}", methods=["GET"])
async def sim_proxy(path: str, request: Request):
    qs = str(request.url.query)
    url = f"{SIMULATOR_URL}/{path}" + (f"?{qs}" if qs else "")
    async with httpx.AsyncClient(timeout=10.0) as client:
        resp = await client.get(url)
        return JSONResponse(resp.json(), status_code=resp.status_code)


# ─── Interactive Claude Endpoints ────────────────────────────────────────────

AWS_REGION = os.environ.get("AWS_REGION", "us-east-1")
MODEL_ID = os.environ.get("BEDROCK_MODEL_ID", "us.anthropic.claude-haiku-4-5-20251001-v1:0")
bedrock_client = boto3.client("bedrock-runtime", region_name=AWS_REGION)

STORES_LIST = ["SFO-Union-Square", "NYC-Fifth-Ave", "CHI-Michigan-Ave",
               "LAX-Grove", "LDN-Regent-St", "TYO-Omotesando", "SYD-CBD"]

INTERACTIVE_TOOLS = [
    {"name": "query_repair_history", "description": "Query lot-wide repair patterns for a serial prefix.",
     "input_schema": {"type": "object", "properties": {"serial_prefix": {"type": "string"}}, "required": ["serial_prefix"]}},
    {"name": "check_parts_across_regions", "description": "Check component inventory across all stores.",
     "input_schema": {"type": "object", "properties": {"component": {"type": "string"}}, "required": ["component"]}},
    {"name": "lookup_engineering_bulletins", "description": "Look up engineering bulletins for a component + model.",
     "input_schema": {"type": "object", "properties": {"component": {"type": "string"}, "device_model": {"type": "string"}}, "required": ["component", "device_model"]}},
]

ENGINEERING_BULLETINS = {
    ("haptic-engine", "Handset Pro 15"): {
        "bulletin_id": "EB-2024-0847", "status": "under_investigation",
        "title": "Haptic Engine Early Failure in Handset Pro 15 (Lot J7Q)",
        "summary": "Recurring haptic engine failures in lot J7Q. Supplier defect in haptic actuator mounting bracket. Do NOT attempt in-store replacement.",
        "affected_lots": ["J7Q"], "recommended_action": "depot-repair",
    },
}


def execute_interactive_tool(tool_name: str, tool_input: dict) -> str:
    if tool_name == "query_repair_history":
        prefix = tool_input.get("serial_prefix", "")
        stats = get_lot_stats(r, prefix, window_seconds=600)
        return json.dumps({"serial_prefix": prefix, "devices": stats["device_count"],
                           "recurring": stats["recurring_count"], "symptoms": stats["symptoms"]})
    elif tool_name == "check_parts_across_regions":
        component = tool_input.get("component", "")
        results = {}
        for store_name in STORES_LIST:
            parts = get_parts(r, store_name, component)
            results[store_name] = {"units_on_hand": parts.get("units_on_hand") if parts else "unknown"}
        return json.dumps({"component": component, "regions": results})
    elif tool_name == "lookup_engineering_bulletins":
        key = (tool_input.get("component", ""), tool_input.get("device_model", ""))
        bulletin = ENGINEERING_BULLETINS.get(key)
        return json.dumps({"found": bool(bulletin), **(bulletin or {"message": "No active bulletins"})})
    return json.dumps({"error": "Unknown tool"})


def call_claude_interactive(system: str, user_msg: str, max_rounds: int = 3) -> str:
    messages = [{"role": "user", "content": user_msg}]
    for _ in range(max_rounds):
        resp = bedrock_client.invoke_model(
            modelId=MODEL_ID, contentType="application/json", accept="application/json",
            body=json.dumps({"anthropic_version": "bedrock-2023-05-31", "max_tokens": 1024,
                             "system": system, "tools": INTERACTIVE_TOOLS, "messages": messages}),
        )
        body = json.loads(resp["body"].read())
        content = body.get("content", [])
        messages.append({"role": "assistant", "content": content})
        if body.get("stop_reason") == "tool_use":
            tool_results = []
            for block in content:
                if block.get("type") == "tool_use":
                    result = execute_interactive_tool(block["name"], block["input"])
                    tool_results.append({"type": "tool_result", "tool_use_id": block["id"], "content": result})
            messages.append({"role": "user", "content": tool_results})
        else:
            for block in content:
                if block.get("type") == "text":
                    return block["text"]
            break
    return "Unable to generate a response."


class AskRequest(BaseModel):
    appointment_id: str
    question: str


class OverrideRequest(BaseModel):
    appointment_id: str
    new_path: str
    reason: str = ""


@app.post("/ask")
async def ask_claude(req: AskRequest):
    brief_raw = r.get(f"brief:{req.appointment_id}")
    if not brief_raw:
        return JSONResponse({"error": "Brief not found"}, status_code=404)
    brief = json.loads(brief_raw)

    system = """You are an expert Genius Bar assistant helping a technician understand a triage decision.
You have access to tools to look up repair history, parts inventory, and engineering bulletins.
Answer concisely and specifically based on the device data. If the technician asks about alternatives, explain tradeoffs."""

    context = f"""## Appointment Brief
- ID: {brief.get('appointment_id')}
- Device: {brief.get('device_model')} (Serial: {brief.get('serial_number')})
- Issue: {brief.get('issue_category')}
- Service Path: {brief.get('recommended_service_path')}
- Escalation: {brief.get('escalation_level')} — {brief.get('escalation_reason') or 'none'}
- Turnaround: {brief.get('estimated_turnaround')}
- Complexity: {brief.get('repair_complexity')}
- Confidence: {brief.get('confidence')}
- Symptom: {brief.get('customer_symptom')}

## Technician's Question
{req.question}"""

    try:
        answer = call_claude_interactive(system, context)
        return {"appointment_id": req.appointment_id, "question": req.question, "answer": answer}
    except Exception as e:
        logger.exception("Ask Claude failed")
        return JSONResponse({"error": str(e)}, status_code=500)


@app.post("/override")
async def override_path(req: OverrideRequest):
    brief_raw = r.get(f"brief:{req.appointment_id}")
    if not brief_raw:
        return JSONResponse({"error": "Brief not found"}, status_code=404)
    brief = json.loads(brief_raw)
    original_path = brief.get("recommended_service_path", "unknown")

    system = """You are an expert Genius Bar risk assessor. A technician is overriding an AI-recommended service path.
Evaluate the risks of the override. Use your tools to check engineering bulletins and repair history if relevant.
Be direct about risks but respect the technician's autonomy. Suggest follow-up actions to mitigate risk."""

    context = f"""## Override Request
- Appointment: {brief.get('appointment_id')}
- Device: {brief.get('device_model')} (Serial: {brief.get('serial_number')}, Lot: {(brief.get('serial_number') or '')[:3]})
- Original recommendation: {original_path}
- Technician's override: {req.new_path}
- Technician's reason: {req.reason or 'Not specified'}
- Original issue: {brief.get('issue_category')}
- Original escalation reason: {brief.get('escalation_reason') or 'None'}
- Symptom: {brief.get('customer_symptom')}

Assess the risks of changing from {original_path} to {req.new_path} and recommend follow-up actions."""

    try:
        risk_assessment = call_claude_interactive(system, context)
        override_record = {
            "appointment_id": req.appointment_id, "timestamp": time.time(),
            "original_path": original_path, "new_path": req.new_path,
            "reason": req.reason, "risk_assessment": risk_assessment,
            "device_model": brief.get("device_model"), "serial_number": brief.get("serial_number"),
        }
        r.lpush("overrides:log", json.dumps(override_record))
        r.ltrim("overrides:log", 0, 99)
        return override_record
    except Exception as e:
        logger.exception("Override assessment failed")
        return JSONResponse({"error": str(e)}, status_code=500)


@app.get("/overrides")
async def get_overrides():
    items = r.lrange("overrides:log", 0, 49)
    return {"count": len(items), "overrides": [json.loads(i) for i in items]}


class InjectRequest(BaseModel):
    store: str = "SFO-Union-Square"
    device_model: str = "Handset Pro 15"
    serial_prefix: str = "J7Q"
    symptom: str = "haptic-not-working"
    appointment_type: str = "hardware"
    warranty_status: str = "in-warranty"


@app.post("/inject")
async def inject_appointment(req: InjectRequest):
    import random
    appt = {
        "appointment_id": f"APT-{random.randint(90000,99999)}",
        "store": req.store,
        "device_model": req.device_model,
        "serial_prefix": req.serial_prefix,
        "serial_number": f"{req.serial_prefix}{random.randint(100000,999999)}",
        "appointment_type": req.appointment_type,
        "symptom_description": req.symptom,
        "customer_description": f"Device experiencing {req.symptom.replace('-',' ')}",
        "slot_time": f"2024-{random.randint(1,12):02d}-{random.randint(1,28):02d}T{random.randint(9,17):02d}:00:00",
        "warranty_status": req.warranty_status,
    }
    from shared.redis_client import publish_appointment, track_lot_appointment
    publish_appointment(r, appt)
    track_lot_appointment(r, req.serial_prefix, appt["serial_number"], req.symptom, store=req.store)
    return {"status": "injected", "appointment": appt}


class RetriageRequest(BaseModel):
    appointment_id: str


@app.post("/retriage")
async def retriage(req: RetriageRequest):
    brief_raw = r.get(f"brief:{req.appointment_id}")
    if not brief_raw:
        return JSONResponse({"error": "Brief not found — can only re-triage existing briefs"}, status_code=404)
    brief = json.loads(brief_raw)
    appt = {
        "appointment_id": brief.get("appointment_id"),
        "store": brief.get("store"),
        "device_model": brief.get("device_model"),
        "serial_prefix": (brief.get("serial_number") or "")[:3],
        "serial_number": brief.get("serial_number"),
        "appointment_type": "hardware",
        "symptom_description": brief.get("issue_category", ""),
        "customer_description": brief.get("customer_symptom", ""),
        "slot_time": brief.get("slot_time", ""),
        "warranty_status": brief.get("warranty_status", ""),
    }
    from shared.redis_client import publish_appointment
    publish_appointment(r, appt)
    return {"status": "re-queued for triage", "appointment_id": req.appointment_id}


STATIC_DIR = Path(__file__).parent / "static"
if STATIC_DIR.exists():
    app.mount("/", StaticFiles(directory=str(STATIC_DIR), html=True), name="static")

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8090)
