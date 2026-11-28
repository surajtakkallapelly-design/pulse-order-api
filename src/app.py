import json
import os
import random
import time
import uuid
from datetime import datetime, timezone
from decimal import Decimal

import boto3
from botocore.exceptions import ClientError

dynamodb = boto3.resource("dynamodb")
TABLE_NAME = os.environ.get("ORDERS_TABLE", "pulse-orders-v1")


class DownstreamTimeoutError(Exception):
    """Raised when the downstream payment/fulfillment gateway fails or times out."""


def call_downstream_fulfillment(order_id: str, amount: float, simulate_flaky: bool = False) -> dict:
    """
    Simulates a synchronous downstream payment/fulfillment HTTP call.
    In production this is a third-party webhook/payment gateway with 300-800ms latency
    and occasional transient 5xx failures.
    """
    base_ms = int(os.environ.get("DOWNSTREAM_LATENCY_MS", "450"))
    jitter_ms = random.randint(0, 250)
    time.sleep((base_ms + jitter_ms) / 1000.0)

    if simulate_flaky and random.random() < 0.25:
        raise DownstreamTimeoutError(f"Downstream gateway 504 timeout for order {order_id}")

    return {"gateway_ref": f"gw_{uuid.uuid4().hex[:10]}", "status": "CONFIRMED"}


def _json_response(status_code: int, body: dict) -> dict:
    return {
        "statusCode": status_code,
        "headers": {"Content-Type": "application/json"},
        "body": json.dumps(body, default=str),
    }


def lambda_handler(event: dict, context=None) -> dict:
    """Synchronous v1 API handler: validates, calls downstream inline, writes to DynamoDB."""
    route_key = event.get("routeKey", "")
    method = event.get("requestContext", {}).get("http", {}).get("method", "")
    path = event.get("rawPath", "")

    table = dynamodb.Table(TABLE_NAME)

    # POST /orders — synchronous processing with no idempotency or queue buffering
    if route_key == "POST /orders" or (method == "POST" and path == "/orders"):
        try:
            payload = json.loads(event.get("body") or "{}")
        except json.JSONDecodeError:
            return _json_response(400, {"error": "Invalid JSON body"})

        customer_id = payload.get("customer_id")
        amount = payload.get("amount")
        if not customer_id or amount is None:
            return _json_response(400, {"error": "customer_id and amount are required"})

        # Bug / anti-pattern: generates a fresh order_id every call instead of honoring
        # an idempotency key, so webhook retries create duplicate orders.
        order_id = payload.get("order_id") or f"ord_{uuid.uuid4().hex[:12]}"
        simulate_flaky = bool(payload.get("simulate_flaky", False))

        # Anti-pattern: synchronous downstream call inside the request-response cycle
        try:
            downstream = call_downstream_fulfillment(
                order_id=order_id,
                amount=float(amount),
                simulate_flaky=simulate_flaky,
            )
        except DownstreamTimeoutError as exc:
            # Request fails completely and is lost unless client retries
            return _json_response(504, {"error": str(exc), "order_id": order_id})

        item = {
            "order_id": order_id,
            "customer_id": str(customer_id),
            "amount": Decimal(str(amount)),
            "status": downstream["status"],
            "gateway_ref": downstream["gateway_ref"],
            "created_at": datetime.now(timezone.utc).isoformat(),
            # Anti-pattern: stores raw card_last4 / internal metadata unredacted
            "raw_payload": json.dumps(payload),
        }

        # Anti-pattern: unconditional put_item overwrites or duplicates without ConditionExpression
        table.put_item(Item=item)
        return _json_response(201, {"order_id": order_id, "status": item["status"]})

    # GET /orders/{order_id}
    if route_key == "GET /orders/{order_id}" or (method == "GET" and path.startswith("/orders/")):
        order_id = (event.get("pathParameters") or {}).get("order_id") or path.split("/")[-1]
        resp = table.get_item(Key={"order_id": order_id})
        item = resp.get("Item")
        if not item:
            return _json_response(404, {"error": "Order not found"})
        return _json_response(200, item)

    # GET /orders — anti-pattern: full-table Scan without pagination
    if route_key == "GET /orders" or (method == "GET" and path == "/orders"):
        resp = table.scan()
        return _json_response(200, {"orders": resp.get("Items", []), "count": resp.get("Count", 0)})

    return _json_response(404, {"error": "Route not found"})
