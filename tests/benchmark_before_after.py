"""Side-by-side Before (v1) vs After (v2) benchmark for PulseOrder API."""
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
from benchmark_v1 import percentile, run_v1_benchmark


@mock_aws
def run_v2_benchmark(num_requests: int = 40, duplicate_retries: int = 5) -> dict:
    os.environ["AWS_DEFAULT_REGION"] = "us-east-1"
    os.environ["ORDERS_TABLE"] = "pulse-orders-v2"
    os.environ["DOWNSTREAM_LATENCY_MS"] = "350"

    ddb = boto3.resource("dynamodb", region_name="us-east-1")
    table = ddb.create_table(
        TableName="pulse-orders-v2",
        KeySchema=[{"AttributeName": "order_id", "KeyType": "HASH"}],
        AttributeDefinitions=[
            {"AttributeName": "order_id", "AttributeType": "S"},
            {"AttributeName": "customer_id", "AttributeType": "S"},
            {"AttributeName": "created_at", "AttributeType": "S"},
        ],
        GlobalSecondaryIndexes=[{
            "IndexName": "customer_id-created_at-index",
            "KeySchema": [
                {"AttributeName": "customer_id", "KeyType": "HASH"},
                {"AttributeName": "created_at", "KeyType": "RANGE"},
            ],
            "Projection": {"ProjectionType": "ALL"},
        }],
        BillingMode="PAY_PER_REQUEST",
    )
    table.wait_until_exists()

    sqs = boto3.client("sqs", region_name="us-east-1")
    dlq_url = sqs.create_queue(QueueName="pulse-orders-dlq")["QueueUrl"]
    dlq_arn = sqs.get_queue_attributes(QueueUrl=dlq_url, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
    queue_url = sqs.create_queue(
        QueueName="pulse-orders-queue",
        Attributes={
            "RedrivePolicy": json.dumps({"deadLetterTargetArn": dlq_arn, "maxReceiveCount": "3"})
        },
    )["QueueUrl"]
    os.environ["ORDERS_QUEUE_URL"] = queue_url

    import ingest
    import worker

    latencies_ms = []
    accepted = 0
    failed = 0

    def send_order(i: int):
        event = {
            "routeKey": "POST /orders",
            "body": json.dumps({
                "customer_id": f"cust_{i % 10}",
                "amount": 49.99,
                "idempotency_key": f"order_burst_{i}",
                "simulate_flaky": True,
            }),
        }
        t0 = time.perf_counter()
        resp = ingest.lambda_handler(event)
        elapsed = (time.perf_counter() - t0) * 1000.0
        return resp["statusCode"], elapsed

    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        for status, elapsed in pool.map(send_order, range(num_requests)):
            latencies_ms.append(elapsed)
            if status in (200, 202):
                accepted += 1
            else:
                failed += 1

    # Simulate SQS worker draining with retries + DLQ fallback
    confirmed = 0
    dlq_routed = 0
    attempts = {}
    while True:
        msgs = sqs.receive_message(QueueUrl=queue_url, MaxNumberOfMessages=10).get("Messages", [])
        if not msgs:
            break
        records = [{"messageId": m["MessageId"], "body": m["Body"]} for m in msgs]
        res = worker.lambda_handler({"Records": records})
        failed_ids = {f["itemIdentifier"] for f in res["batchItemFailures"]}
        for m in msgs:
            mid = m["MessageId"]
            if mid not in failed_ids:
                sqs.delete_message(QueueUrl=queue_url, ReceiptHandle=m["ReceiptHandle"])
                confirmed += 1
            else:
                attempts[mid] = attempts.get(mid, 0) + 1
                if attempts[mid] >= 3:
                    sqs.send_message(QueueUrl=dlq_url, MessageBody=m["Body"])
                    sqs.delete_message(QueueUrl=queue_url, ReceiptHandle=m["ReceiptHandle"])
                    dlq_routed += 1

    # Duplicate webhook retry test
    idem_key = f"idem_{uuid.uuid4().hex[:8]}"
    for _ in range(duplicate_retries):
        ingest.lambda_handler({
            "routeKey": "POST /orders",
            "body": json.dumps({
                "customer_id": "cust_retry",
                "amount": 99.00,
                "idempotency_key": idem_key,
                "simulate_flaky": False,
            }),
        })

    items = table.scan().get("Items", [])
    retry_orders = [x for x in items if x.get("customer_id") == "cust_retry"]

    return {
        "version": "v2 (Post-Review: Async SQS + DLQ + Idempotent)",
        "total_requests": num_requests,
        "http_2xx_accepted": accepted,
        "http_5xx_failed_dropped": failed,
        "failure_rate_pct": round((failed / num_requests) * 100.0, 1),
        "p50_latency_ms": round(statistics.median(latencies_ms), 1),
        "p95_latency_ms": round(percentile(latencies_ms, 95), 1),
        "duplicate_orders_on_5_retries": len(retry_orders),
        "worker_confirmed": confirmed,
        "dlq_isolated": dlq_routed,
    }


if __name__ == "__main__":
    v1 = run_v1_benchmark()
    v2 = run_v2_benchmark()
    print(json.dumps({"before": v1, "after": v2}, indent=2))
