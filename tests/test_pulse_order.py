"""Pytest suite verifying v2 Well-Architected fixes (REL04-BP02, REL04-BP04)."""
import json
import os

import boto3
import pytest
from moto import mock_aws

import sys
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))


@mock_aws
def test_v2_idempotent_ingest_and_async_worker():
    os.environ["AWS_DEFAULT_REGION"] = "us-east-1"
    os.environ["ORDERS_TABLE"] = "pulse-orders-v2"
    os.environ["DOWNSTREAM_LATENCY_MS"] = "10"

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

    # 1. Send same idempotency_key 5 times — should create exactly 1 order & 1 SQS message
    payload = {"customer_id": "cust_42", "amount": 125.50, "idempotency_key": "wh_evt_999"}
    responses = [ingest.lambda_handler({"routeKey": "POST /orders", "body": json.dumps(payload)}) for _ in range(5)]

    assert responses[0]["statusCode"] == 202
    assert all(r["statusCode"] == 200 for r in responses[1:])
    assert all(json.loads(r["body"]).get("idempotent_replay") is True for r in responses[1:])

    order_id = json.loads(responses[0]["body"])["order_id"]

    # 2. Verify only 1 message in SQS and process it via worker
    msgs = sqs.receive_message(QueueUrl=queue_url, MaxNumberOfMessages=10).get("Messages", [])
    assert len(msgs) == 1

    worker_resp = worker.lambda_handler({
        "Records": [{"messageId": msgs[0]["MessageId"], "body": msgs[0]["Body"]}]
    })
    assert worker_resp["batchItemFailures"] == []

    # 3. Verify DynamoDB order is CONFIRMED and GSI query works
    item = table.get_item(Key={"order_id": order_id})["Item"]
    assert item["status"] == "CONFIRMED"
    assert "gateway_ref" in item

    query_resp = ingest.lambda_handler({
        "routeKey": "GET /orders",
        "queryStringParameters": {"customer_id": "cust_42"},
    })
    assert query_resp["statusCode"] == 200
    assert json.loads(query_resp["body"])["count"] == 1
