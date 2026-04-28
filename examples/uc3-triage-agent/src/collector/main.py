"""Collector Agent: SSE streams from simulator → Redis queues and indexes."""
from __future__ import annotations

import asyncio
import json
import logging
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import httpx
import redis

from shared.redis_client import (
    get_redis, publish_appointment, store_diagnostics, store_repair, store_parts,
    track_lot_appointment, track_lot_recurring, track_lot_os_version,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s [collector] %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

SIMULATOR_URL = os.environ.get(
    "SIMULATOR_URL",
    "http://techcompany-sim-uc3.techcompany-sim.svc.cluster.local:8003",
)

SOURCES = {
    "appointment-queue": "appointment",
    "device-diagnostics": "diagnostics",
    "repair-history": "repair",
    "parts-scheduling": "parts",
}


async def stream_source(source: str, source_type: str, r: redis.Redis):
    url = f"{SIMULATOR_URL}/{source}/events/stream"
    while True:
        try:
            async with httpx.AsyncClient(timeout=None) as client:
                async with client.stream("GET", url) as resp:
                    resp.raise_for_status()
                    logger.info("SSE connected: %s", source)
                    buffer = ""
                    async for chunk in resp.aiter_text():
                        buffer += chunk
                        while "\r\n\r\n" in buffer or "\n\n" in buffer:
                            sep = "\r\n\r\n" if "\r\n\r\n" in buffer else "\n\n"
                            message, buffer = buffer.split(sep, 1)
                            event = parse_sse(message)
                            if event:
                                process_event(r, source_type, event)
        except asyncio.CancelledError:
            return
        except Exception:
            logger.warning("SSE disconnected from %s — reconnecting in 2s", source)
            await asyncio.sleep(2)


def parse_sse(message: str) -> dict | None:
    data_lines = []
    for line in message.split("\n"):
        if line.startswith("data:"):
            data_lines.append(line[5:].strip())
    if not data_lines:
        return None
    try:
        return json.loads("\n".join(data_lines))
    except json.JSONDecodeError:
        return None


def process_event(r: redis.Redis, source_type: str, event: dict):
    data = event.get("data", {})

    if source_type == "appointment":
        publish_appointment(r, data)
        prefix = data.get("serial_prefix", "")
        serial = data.get("serial_number", "")
        symptom = data.get("symptom_description", "")
        store_name = data.get("store", "")
        if prefix and serial:
            track_lot_appointment(r, prefix, serial, symptom, store=store_name)

    elif source_type == "diagnostics":
        serial = data.get("serial_number")
        if serial:
            store_diagnostics(r, serial, data)
            prefix = serial[:3] if len(serial) >= 3 else ""
            os_ver = data.get("os_version", "")
            if prefix and os_ver:
                track_lot_os_version(r, prefix, serial, os_ver)

    elif source_type == "repair":
        serial = data.get("serial_number")
        if serial:
            store_repair(r, serial, data)
            if data.get("outcome") == "recurring":
                prefix = serial[:3]
                component = data.get("component_replaced", "")
                store_name = data.get("store", "")
                track_lot_recurring(r, prefix, serial, store=store_name, component=component)

    elif source_type == "parts":
        store_name = data.get("store", "unknown")
        component = data.get("component_type", "unknown")
        store_parts(r, store_name, component, data)


async def main():
    logger.info("Collector Agent starting — simulator=%s", SIMULATOR_URL)
    r = get_redis()
    r.ping()
    logger.info("Redis connected")

    tasks = [
        asyncio.create_task(stream_source(source, stype, r))
        for source, stype in SOURCES.items()
    ]
    await asyncio.gather(*tasks)


if __name__ == "__main__":
    asyncio.run(main())
