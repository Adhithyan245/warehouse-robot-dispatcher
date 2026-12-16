import os

import pytest

from dispatcher.config import Settings


@pytest.fixture
def settings():
    # endpoint_url=None so moto intercepts; tiny backoff so retries are instant.
    return Settings(endpoint_url=None, region="us-east-1", visibility_timeout_s=30, max_receive_count=3,
                    retry_backoff_s=0, lease_s=30, failure_rate=0.0, metrics_enabled=False, worker_id="w1")


@pytest.fixture
def aws(settings, monkeypatch):
    """In-process fake AWS with the project's queues and table already created."""
    from moto import mock_aws

    from dispatcher import infra
    from dispatcher.aws import client

    for k, v in {"AWS_ACCESS_KEY_ID": "test", "AWS_SECRET_ACCESS_KEY": "test", "AWS_DEFAULT_REGION": "us-east-1"}.items():
        monkeypatch.setenv(k, v)
    # Clear every endpoint override, including per-service ones like AWS_ENDPOINT_URL_SQS:
    # boto3 honours those by itself, and would send "mocked" calls to a real local stack.
    for k in [k for k in os.environ if k.startswith("AWS_ENDPOINT_URL")]:
        monkeypatch.delenv(k)
    with mock_aws():
        urls = infra.create_queues(settings)
        infra.create_ledger(settings)
        yield {
            "sqs": client("sqs", settings),
            "ddb": client("dynamodb", settings),
            "cw": client("cloudwatch", settings),
            "task_url": urls["task_queue"],
            "dlq_url": urls["dlq"],
        }


def pytest_collection_modifyitems(config, items):
    if os.environ.get("RUN_INTEGRATION") == "1":
        return
    skip = pytest.mark.skip(reason="set RUN_INTEGRATION=1 with the compose stack running")
    for item in items:
        if "integration" in item.keywords:
            item.add_marker(skip)
