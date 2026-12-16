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
    monkeypatch.delenv("AWS_ENDPOINT_URL", raising=False)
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
