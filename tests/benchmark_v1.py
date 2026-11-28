"""Before-and-After benchmark harness for PulseOrder API.

Uses moto to run real boto3 DynamoDB/SQS/CloudWatch calls locally without mocks
of business logic, measuring P50/P95 latency, failure rate under downstream
instability, and duplicate-order prevention under webhook retries.
"""
import concurrent.futures
import json
import os
import statistics
import sys
import time
import uuid

import boto3
from moto import mock_aws

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))


def percentile(values: list[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = min(len(ordered) - 1, int(round((pct / 100.0) * (len(ordered) - 1))))
    return ordered[idx]


@mock_aws
def run_v1_benchmark(num_requests: int = 40, duplicate_retries: int = 5) -> dict:
    os.environ["ORDERS_TABLE"] = "pulse-orders-v1"
    os.environ["DOWNSTREAM_LATENCY_MS"] = "350"
    os.environ["AWS_DEFAULT_REGION"] = "us-east-1"

    ddb = boto3.resource("dynamodb", region_name="us-east-1")
    table = ddb.create_table(
        TableName="pulse-orders-v1",
        KeySchema=[{"AttributeName": "order_id", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "order_id", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    table.wait_until_exists()

    import app as v1_app

    latencies_ms = []
    successes = 0
    failures = 0

    def send_order(i: int):
        event = {
            "routeKey": "POST /orders",
            "body": json.dumps({
                "customer_id": f"cust_{i % 10}",
                "amount": 49.99,
                "simulate_flaky": True,
            }),
        }
        t0 = time.perf_counter()
        resp = v1_app.lambda_handler(event)
        elapsed = (time.perf_counter() - t0) * 1000.0
        return resp["statusCode"], elapsed

    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        for status, elapsed in pool.map(send_order, range(num_requests)):
            latencies_ms.append(elapsed)
            if status == 201:
                successes += 1
            else:
                failures += 1

    # Duplicate webhook retry test: same idempotency_key sent N times without order_id
    idem_key = f"idem_{uuid.uuid4().hex[:8]}"
    for _ in range(duplicate_retries):
        v1_app.lambda_handler({
            "routeKey": "POST /orders",
            "body": json.dumps({
                "customer_id": "cust_retry",
                "amount": 99.00,
                "idempotency_key": idem_key,
                "simulate_flaky": False,
            }),
        })

    scan_items = table.scan().get("Items", [])
    retry_orders = [x for x in scan_items if x.get("customer_id") == "cust_retry"]

    return {
        "version": "v1 (Pre-Review: Synchronous)",
        "total_requests": num_requests,
        "http_2xx_accepted": successes,
        "http_5xx_failed_dropped": failures,
        "failure_rate_pct": round((failures / num_requests) * 100.0, 1),
        "p50_latency_ms": round(statistics.median(latencies_ms), 1),
        "p95_latency_ms": round(percentile(latencies_ms, 95), 1),
        "duplicate_orders_on_5_retries": len(retry_orders),
    }


if __name__ == "__main__":
    result = run_v1_benchmark()
    print(json.dumps(result, indent=2))
