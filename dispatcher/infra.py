"""Create / destroy every AWS resource this project uses.

    python -m dispatcher.infra up        # queues, DLQ, ledger table, dashboard
    python -m dispatcher.infra down      # delete all of the above
    python -m dispatcher.infra status    # show what exists

Works against LocalStack (AWS_ENDPOINT_URL set) or real AWS (unset).
Everything stays inside the AWS free tier at this project's scale; see README.
"""
from __future__ import annotations

import json
import os
import sys
import time

from botocore.exceptions import ClientError

from .aws import client
from .config import Settings, get_settings

# boto3 table waiters poll every 20 s by default; a local table is ready in well under 1 s.
FAST_WAIT = {"Delay": 1, "MaxAttempts": 120}


def create_queues(s: Settings) -> dict[str, str]:
    sqs = client("sqs", s)
    dlq_url = sqs.create_queue(
        QueueName=s.dlq,
        # Keep dead letters for the SQS maximum (14 days) so they can be inspected.
        Attributes={"MessageRetentionPeriod": str(14 * 24 * 3600)},
    )["QueueUrl"]
    dlq_arn = sqs.get_queue_attributes(QueueUrl=dlq_url, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]

    task_url = sqs.create_queue(
        QueueName=s.task_queue,
        Attributes={
            "VisibilityTimeout": str(s.visibility_timeout_s),
            "ReceiveMessageWaitTimeSeconds": "20",  # long polling: fewer empty receives
            "RedrivePolicy": json.dumps({"deadLetterTargetArn": dlq_arn, "maxReceiveCount": str(s.max_receive_count)}),
        },
    )["QueueUrl"]
    return {"task_queue": task_url, "dlq": dlq_url}


def create_ledger(s: Settings) -> None:
    ddb = client("dynamodb", s)
    # PROVISIONED 25/25 sits inside DynamoDB's always-free allowance but throttles
    # at ~25 writes/s. PAY_PER_REQUEST scales freely and costs cents per 10k tasks.
    billing = os.environ.get("LEDGER_BILLING", "PAY_PER_REQUEST")
    extra = {"ProvisionedThroughput": {"ReadCapacityUnits": 25, "WriteCapacityUnits": 25}} if billing == "PROVISIONED" else {}
    try:
        ddb.create_table(
            TableName=s.ledger_table,
            AttributeDefinitions=[{"AttributeName": "task_id", "AttributeType": "S"}],
            KeySchema=[{"AttributeName": "task_id", "KeyType": "HASH"}],
            BillingMode=billing,
            **extra,
        )
    except ClientError as e:
        if e.response["Error"]["Code"] != "ResourceInUseException":
            raise
    ddb.get_waiter("table_exists").wait(TableName=s.ledger_table, WaiterConfig=FAST_WAIT)


def dashboard_body(s: Settings) -> dict:
    ns = s.metrics_namespace
    return {
        "widgets": [
            {
                "type": "metric", "x": 0, "y": 0, "width": 12, "height": 6,
                "properties": {
                    "title": "Queue depth",
                    "region": s.region, "stat": "Maximum", "period": 60,
                    "metrics": [
                        ["AWS/SQS", "ApproximateNumberOfMessagesVisible", "QueueName", s.task_queue],
                        ["AWS/SQS", "ApproximateNumberOfMessagesNotVisible", "QueueName", s.task_queue],
                        ["AWS/SQS", "ApproximateNumberOfMessagesVisible", "QueueName", s.dlq],
                    ],
                },
            },
            {
                "type": "metric", "x": 12, "y": 0, "width": 12, "height": 6,
                "properties": {
                    "title": "Completions and failures (per minute)",
                    "region": s.region, "stat": "Sum", "period": 60,
                    "metrics": [
                        [ns, "TasksCompleted"],
                        [ns, "TaskFailures"],
                        [ns, "DuplicateDeliveries"],
                        [ns, "TasksCreated"],
                    ],
                },
            },
            {
                "type": "metric", "x": 0, "y": 6, "width": 12, "height": 6,
                "properties": {
                    "title": "Pick latency (ms)",
                    "region": s.region, "period": 60,
                    "metrics": [[ns, "PickLatencyMs", {"stat": "Average"}], [ns, "PickLatencyMs", {"stat": "Maximum"}]],
                },
            },
        ]
    }


def create_dashboard(s: Settings) -> None:
    cw = client("cloudwatch", s)
    cw.put_dashboard(DashboardName=s.metrics_namespace, DashboardBody=json.dumps(dashboard_body(s)))


def up(s: Settings) -> None:
    urls = create_queues(s)
    create_ledger(s)
    try:
        create_dashboard(s)
    except ClientError as e:  # older LocalStack builds lack dashboards; not fatal
        print(f"dashboard skipped: {e}", file=sys.stderr)
    print(json.dumps({"queues": urls, "ledger_table": s.ledger_table, "dashboard": s.metrics_namespace}, indent=2))


def down(s: Settings) -> None:
    sqs, ddb, cw = client("sqs", s), client("dynamodb", s), client("cloudwatch", s)
    for name in (s.task_queue, s.dlq):
        try:
            sqs.delete_queue(QueueUrl=sqs.get_queue_url(QueueName=name)["QueueUrl"])
            print(f"deleted queue {name}")
        except ClientError:
            print(f"queue {name} not found")
    try:
        ddb.delete_table(TableName=s.ledger_table)
        ddb.get_waiter("table_not_exists").wait(TableName=s.ledger_table, WaiterConfig=FAST_WAIT)
        print(f"deleted table {s.ledger_table}")
    except ClientError:
        print(f"table {s.ledger_table} not found")
    try:
        cw.delete_dashboards(DashboardNames=[s.metrics_namespace])
        print(f"deleted dashboard {s.metrics_namespace}")
    except ClientError:
        print("dashboard not found")
    # Custom metrics cannot be deleted; they expire on their own after 15 months
    # and cost nothing once nothing publishes to them.


def status(s: Settings) -> None:
    sqs, ddb = client("sqs", s), client("dynamodb", s)
    print("queues:", sqs.list_queues().get("QueueUrls", []))
    print("tables:", ddb.list_tables().get("TableNames", []))


def purge(s: Settings) -> None:
    """Empty both queues and recreate the ledger: a clean slate for a test run."""
    sqs, ddb = client("sqs", s), client("dynamodb", s)
    for name in (s.task_queue, s.dlq):
        sqs.purge_queue(QueueUrl=sqs.get_queue_url(QueueName=name)["QueueUrl"])
    ddb.delete_table(TableName=s.ledger_table)
    ddb.get_waiter("table_not_exists").wait(TableName=s.ledger_table, WaiterConfig=FAST_WAIT)
    create_ledger(s)
    time.sleep(1)


if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else "status"
    {"up": up, "down": down, "status": status, "purge": purge}[cmd](get_settings())
