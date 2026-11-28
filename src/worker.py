"""v2 Worker Lambda: Processes SQS order batches with partial-batch failure reporting."""
import json
import os
import random
import time
import uuid
from datetime import datetime, timezone

import boto3


class DownstreamTimeoutError(Exception):
    """Raised when the downstream payment/fulfillment gateway fails or times out."""


def call_downstream_fulfillment(order_id: str, amount: float, simulate_flaky: bool = False) -> dict:
    base_ms = int(os.environ.get("DOWNSTREAM_LATENCY_MS", "350"))
    jitter_ms = random.randint(0, 150)
    time.sleep((base_ms + jitter_ms) / 1000.0)

    if simulate_flaky and random.random() < 0.25:
        raise DownstreamTimeoutError(f"Downstream gateway 504 timeout for order {order_id}")

    return {"gateway_ref": f"gw_{uuid.uuid4().hex[:10]}", "status": "CONFIRMED"}


def lambda_handler(event: dict, context=None) -> dict:
    region = os.environ.get("AWS_DEFAULT_REGION", "us-east-1")
    ddb = boto3.resource("dynamodb", region_name=region)
    table = ddb.Table(os.environ.get("ORDERS_TABLE", "pulse-orders-v2"))

    batch_item_failures = []
    for record in event.get("Records", []):
        msg_id = record["messageId"]
        try:
            body = json.loads(record["body"])
            order_id = body["order_id"]
            downstream = call_downstream_fulfillment(
                order_id=order_id,
                amount=float(body["amount"]),
                simulate_flaky=bool(body.get("simulate_flaky", False)),
            )
            table.update_item(
                Key={"order_id": order_id},
                UpdateExpression="SET #s = :s, gateway_ref = :g, confirmed_at = :c",
                ConditionExpression="attribute_exists(order_id)",
                ExpressionAttributeNames={"#s": "status"},
                ExpressionAttributeValues={
                    ":s": downstream["status"],
                    ":g": downstream["gateway_ref"],
                    ":c": datetime.now(timezone.utc).isoformat(),
                },
            )
        except Exception:
            # Report only the failed message so healthy messages in the batch are deleted
            batch_item_failures.append({"itemIdentifier": msg_id})

    return {"batchItemFailures": batch_item_failures}
