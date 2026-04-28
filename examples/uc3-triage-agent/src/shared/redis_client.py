"""Shared Redis client for inter-agent communication."""
from __future__ import annotations

import json
import os
import logging
import time

import redis

logger = logging.getLogger(__name__)

REDIS_HOST = os.environ.get("REDIS_ADDR", "redis.techcompany-sim.svc.cluster.local")
REDIS_CONN_PORT = 6379

QUEUE_APPOINTMENTS = "queue:appointments"
QUEUE_TRIAGE_RESULTS = "queue:triage_results"
QUEUE_ANOMALY_ALERTS = "queue:anomaly_alerts"
KEY_DIAGNOSTICS = "device:diagnostics:{serial_number}"
KEY_REPAIRS = "device:repairs:{serial_number}"
KEY_PARTS = "parts:{store}:{component}"
KEY_PARTS_GLOBAL = "parts:global:{component}"
KEY_LOT_APPOINTMENTS = "lot:appointments:{prefix}"
KEY_LOT_RECURRING = "lot:recurring:{prefix}"


def get_redis() -> redis.Redis:
    return redis.Redis(host=REDIS_HOST, port=REDIS_CONN_PORT, decode_responses=True)


def publish_appointment(r: redis.Redis, appointment: dict):
    r.lpush(QUEUE_APPOINTMENTS, json.dumps(appointment))


def consume_appointment(r: redis.Redis, timeout: int = 5) -> dict | None:
    result = r.brpop(QUEUE_APPOINTMENTS, timeout=timeout)
    if result:
        return json.loads(result[1])
    return None


def publish_triage_result(r: redis.Redis, result: dict):
    r.lpush(QUEUE_TRIAGE_RESULTS, json.dumps(result))


def consume_triage_result(r: redis.Redis, timeout: int = 5) -> dict | None:
    result = r.brpop(QUEUE_TRIAGE_RESULTS, timeout=timeout)
    if result:
        return json.loads(result[1])
    return None


def store_diagnostics(r: redis.Redis, serial_number: str, data: dict):
    key = KEY_DIAGNOSTICS.format(serial_number=serial_number)
    r.set(key, json.dumps(data), ex=600)


def get_diagnostics(r: redis.Redis, serial_number: str) -> dict | None:
    key = KEY_DIAGNOSTICS.format(serial_number=serial_number)
    val = r.get(key)
    return json.loads(val) if val else None


def store_repair(r: redis.Redis, serial_number: str, data: dict):
    key = KEY_REPAIRS.format(serial_number=serial_number)
    r.rpush(key, json.dumps(data))
    r.expire(key, 600)


def get_repairs(r: redis.Redis, serial_number: str) -> list[dict]:
    key = KEY_REPAIRS.format(serial_number=serial_number)
    items = r.lrange(key, 0, -1)
    return [json.loads(i) for i in items]


def store_parts(r: redis.Redis, store: str, component: str, data: dict):
    key = KEY_PARTS.format(store=store, component=component)
    r.set(key, json.dumps(data), ex=300)
    global_key = KEY_PARTS_GLOBAL.format(component=component)
    r.set(global_key, json.dumps(data), ex=300)


def get_parts(r: redis.Redis, store: str, component: str) -> dict | None:
    key = KEY_PARTS.format(store=store, component=component)
    val = r.get(key)
    if val:
        return json.loads(val)
    global_key = KEY_PARTS_GLOBAL.format(component=component)
    val = r.get(global_key)
    return json.loads(val) if val else None


def track_lot_appointment(r: redis.Redis, prefix: str, serial: str, symptom: str, store: str = ""):
    now = time.time()
    key = KEY_LOT_APPOINTMENTS.format(prefix=prefix)
    r.zadd(key, {serial: now})
    r.expire(key, 900)
    sym_key = f"lot:symptoms:{prefix}"
    r.zadd(sym_key, {f"{symptom}:{serial}:{now}": now})
    r.expire(sym_key, 900)
    if store:
        store_key = f"lot:stores:{prefix}"
        r.zadd(store_key, {f"{store}:{serial}:{now}": now})
        r.expire(store_key, 900)


def track_lot_recurring(r: redis.Redis, prefix: str, serial: str, store: str = "", component: str = ""):
    now = time.time()
    key = KEY_LOT_RECURRING.format(prefix=prefix)
    r.zadd(key, {serial: now})
    r.expire(key, 900)
    if component:
        comp_key = f"lot:components:{prefix}"
        r.zadd(comp_key, {f"{component}:{serial}:{now}": now})
        r.expire(comp_key, 900)


def track_lot_os_version(r: redis.Redis, prefix: str, serial: str, os_version: str):
    now = time.time()
    os_key = f"lot:os:{prefix}"
    r.zadd(os_key, {f"{os_version}:{serial}:{now}": now})
    r.expire(os_key, 900)


def get_lot_stats(r: redis.Redis, prefix: str, window_seconds: float = 600.0) -> dict:
    cutoff = time.time() - window_seconds
    appt_key = KEY_LOT_APPOINTMENTS.format(prefix=prefix)
    recur_key = KEY_LOT_RECURRING.format(prefix=prefix)

    r.zremrangebyscore(appt_key, "-inf", cutoff)
    r.zremrangebyscore(recur_key, "-inf", cutoff)

    device_count = r.zcard(appt_key)
    recurring_count = r.zcard(recur_key)

    def _count_field(key_pattern: str) -> dict[str, int]:
        key = key_pattern.format(prefix=prefix)
        r.zremrangebyscore(key, "-inf", cutoff)
        entries = r.zrangebyscore(key, cutoff, "+inf")
        counts: dict[str, int] = {}
        for entry in entries:
            field = entry.split(":")[0]
            counts[field] = counts.get(field, 0) + 1
        return counts

    symptoms = _count_field("lot:symptoms:{prefix}")
    stores = _count_field("lot:stores:{prefix}")
    os_versions = _count_field("lot:os:{prefix}")
    components = _count_field("lot:components:{prefix}")

    timestamps = r.zrangebyscore(appt_key, cutoff, "+inf", withscores=True)
    event_times = sorted(ts for _, ts in timestamps)

    return {
        "device_count": device_count,
        "recurring_count": recurring_count,
        "symptoms": symptoms,
        "stores": stores,
        "os_versions": os_versions,
        "components": components,
        "event_times": event_times,
    }


def get_all_lot_prefixes(r: redis.Redis) -> list[str]:
    keys = r.keys("lot:appointments:*")
    return [k.split(":")[-1] for k in keys]


def publish_anomaly_alert(r: redis.Redis, alert: dict):
    r.lpush(QUEUE_ANOMALY_ALERTS, json.dumps(alert))
    r.lpush("alerts:recent", json.dumps(alert))
    r.ltrim("alerts:recent", 0, 99)


def consume_anomaly_alert(r: redis.Redis, timeout: int = 5) -> dict | None:
    result = r.brpop(QUEUE_ANOMALY_ALERTS, timeout=timeout)
    if result:
        return json.loads(result[1])
    return None


def publish_action(r: redis.Redis, action: dict):
    r.lpush("actions:log", json.dumps(action))
    r.ltrim("actions:log", 0, 199)
