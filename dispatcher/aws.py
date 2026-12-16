"""boto3 client factory. One place decides LocalStack vs real AWS."""
from __future__ import annotations

import os

import boto3
from botocore.config import Config

from .config import Settings

_BOTO_CONFIG = Config(
    retries={"max_attempts": 5, "mode": "standard"},
    max_pool_connections=50,
)


def client(service: str, settings: Settings):
    # Per-service override (e.g. AWS_ENDPOINT_URL_DYNAMODB) wins over the global one,
    # matching boto3's own convention. Only consulted when an endpoint is configured,
    # so tests that pass endpoint_url=None are never redirected.
    endpoint = settings.endpoint_url
    if endpoint:
        endpoint = os.environ.get(f"AWS_ENDPOINT_URL_{service.upper()}") or endpoint
    return boto3.client(
        service,
        region_name=settings.region,
        endpoint_url=endpoint,
        config=_BOTO_CONFIG,
    )


def queue_url(sqs, name: str) -> str:
    return sqs.get_queue_url(QueueName=name)["QueueUrl"]
