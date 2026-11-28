"""v2 Ingest Lambda: Idempotent persistence + async SQS decoupling (REL04-BP02, REL04-BP04)."""
import hashlib
import json
import os
import uuid
from datetime import datetime, timezone
from decimal import Decimal

import boto3
from boto3.dynamodb.conditions import Key
from botocore.exceptions import ClientError


def _clients():
    region = os.environ.get("AWS_DEFAULT_REGION", "us-east-1")
    return (
        boto3.resource("dynamodb", region_name=region),
        boto3.client("sqs", region_name=region),
    )


def _json_response(status_code: int, body: dict) -> dict:
    return {
        "statusCode": status_code,
        "headers": {"Content-Type": "application/json"},
        "body": json.dumps(body, default=str),
    }


def _derive_order_id(payload: dict) -> str:
    """Derive a deterministic order_id when an idempotency_key is provided."""
    if payload.get("order_id"):
        return str(payload["order_id"])
    idem_key = payload.get("idempotency_key")
    if idem_key:
        digest = hashlib.sha256(str(idem_key).encode("utf-8")).hexdigest()[:12]
        return f"ord_{digest}"
    return f"ord_{uuid.uuid4().hex[:12]}"


def lambda_handler(event: dict, context=None) -> dict:
    route_key = event.get("routeKey", "")
    method = event.get("requestContext", {}).get("http", {}).get("method", "")
    path = event.get("rawPath", "")

    ddb, sqs = _clients()
    table = ddb.Table(os.environ.get("ORDERS_TABLE", "pulse-orders-v2"))
    queue_url = os.environ["ORDERS_QUEUE_URL"]

    if route_key == "POST /orders" or (method == "POST" and path == "/orders"):
        try:
            payload = json.loads(event.get("body") or "{}")
        except json.JSONDecodeError:
            return _json_response(400, {"error": "Invalid JSON body"})

        customer_id = payload.get("customer_id")
        amount = payload.get("amount")
        if not customer_id or amount is None:
            return _json_response(400, {"error": "customer_id and amount are required"})

        order_id = _derive_order_id(payload)
        now_iso = datetime.now(timezone.utc).isoformat()

        item = {
            "order_id": order_id,
            "customer_id": str(customer_id),
            "amount": Decimal(str(amount)),
            "status": "PENDING",
            "created_at": now_iso,
        }

        try:
            # REL04-BP04: Conditional write enforces idempotency across webhook retries
            table.put_item(
                Item=item,
                ConditionExpression="attribute_not_exists(order_id)",
            )
        except ClientError as exc:
            if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
                existing = table.get_item(Key={"order_id": order_id}).get("Item", {})
                return _json_response(200, {
                    "order_id": order_id,
                    "status": existing.get("status", "PENDING"),
                    "idempotent_replay": True,
                })
            raise

        # REL04-BP02: Decouple downstream fulfillment via SQS
        sqs.send_message(
            QueueUrl=queue_url,
            MessageBody=json.dumps({
                "order_id": order_id,
                "customer_id": str(customer_id),
                "amount": float(amount),
                "simulate_flaky": bool(payload.get("simulate_flaky", False)),
            }),
        )
        return _json_response(202, {"order_id": order_id, "status": "PENDING"})

    if route_key == "GET /orders/{order_id}" or (method == "GET" and path.startswith("/orders/")):
        order_id = (event.get("pathParameters") or {}).get("order_id") or path.split("/")[-1]
        item = table.get_item(Key={"order_id": order_id}).get("Item")
        if not item:
            return _json_response(404, {"error": "Order not found"})
        return _json_response(200, item)

    if route_key == "GET /orders" or (method == "GET" and path == "/orders"):
        qs = event.get("queryStringParameters") or {}
        customer_id = qs.get("customer_id")
        if customer_id:
            resp = table.query(
                IndexName="customer_id-created_at-index",
                KeyConditionExpression=Key("customer_id").eq(customer_id),
                Limit=int(qs.get("limit", 50)),
            )
        else:
            resp = table.scan(Limit=int(qs.get("limit", 50)))
        return _json_response(200, {"orders": resp.get("Items", []), "count": resp.get("Count", 0)})

    return _json_response(404, {"error": "Route not found"})
