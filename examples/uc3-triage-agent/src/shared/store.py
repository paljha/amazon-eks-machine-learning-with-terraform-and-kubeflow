"""DynamoDB persistence for technician briefs and triage results."""
from __future__ import annotations

import json
import logging
import os
import time
from decimal import Decimal
from typing import Any

import boto3
from boto3.dynamodb.conditions import Key

logger = logging.getLogger(__name__)

TABLE_NAME = os.environ.get("DYNAMODB_TABLE", "uc3-triage-reports")
REGION = os.environ.get("AWS_REGION", "us-east-1")
TTL_DAYS = 30


class BriefStore:
    def __init__(self):
        dynamodb = boto3.resource("dynamodb", region_name=REGION)
        self._table = dynamodb.Table(TABLE_NAME)

    def put_brief(self, brief: dict):
        item = _to_dynamo(brief)
        item["serial_prefix"] = brief.get("serial_number", "UNK")[:3]
        item["timestamp"] = Decimal(str(brief.get("timestamp", time.time())))
        item["ttl"] = int(time.time()) + (TTL_DAYS * 86400)
        try:
            self._table.put_item(Item=item)
        except Exception:
            logger.exception("Failed to store brief")

    def get_briefs_by_prefix(self, serial_prefix: str, limit: int = 20) -> list[dict]:
        try:
            resp = self._table.query(
                KeyConditionExpression=Key("serial_prefix").eq(serial_prefix),
                ScanIndexForward=False,
                Limit=limit,
            )
            return [_from_dynamo(item) for item in resp.get("Items", [])]
        except Exception:
            logger.exception("Failed to query briefs")
            return []

    def get_recent(self, limit: int = 30) -> list[dict]:
        try:
            resp = self._table.scan(Limit=limit * 3)
            items = resp.get("Items", [])
            items.sort(key=lambda x: float(x.get("timestamp", 0)), reverse=True)
            return [_from_dynamo(item) for item in items[:limit]]
        except Exception:
            logger.exception("Failed to scan recent briefs")
            return []


def _to_dynamo(data: dict) -> dict:
    return json.loads(json.dumps(data), parse_float=Decimal, parse_int=Decimal)


def _from_dynamo(item: dict) -> dict:
    return json.loads(json.dumps(item, default=_decimal_default))


def _decimal_default(obj: Any) -> Any:
    if isinstance(obj, Decimal):
        return int(obj) if obj % 1 == 0 else float(obj)
    raise TypeError
