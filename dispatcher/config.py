"""All configuration comes from environment variables.

The same code runs against LocalStack (set AWS_ENDPOINT_URL) or real AWS
(leave it unset and use your normal AWS credentials).
"""
from __future__ import annotations

import os
from dataclasses import dataclass, field


def _env(name: str, default: str) -> str:
    return os.environ.get(name, default)


@dataclass(frozen=True)
class Settings:
    region: str = field(default_factory=lambda: _env("AWS_REGION", "us-east-1"))
    endpoint_url: str | None = field(default_factory=lambda: os.environ.get("AWS_ENDPOINT_URL") or None)

    task_queue: str = field(default_factory=lambda: _env("TASK_QUEUE_NAME", "pick-tasks"))
    dlq: str = field(default_factory=lambda: _env("DLQ_NAME", "pick-tasks-dlq"))
    ledger_table: str = field(default_factory=lambda: _env("LEDGER_TABLE", "task-ledger"))

    # Queue behaviour
    visibility_timeout_s: int = field(default_factory=lambda: int(_env("VISIBILITY_TIMEOUT_S", "30")))
    max_receive_count: int = field(default_factory=lambda: int(_env("MAX_RECEIVE_COUNT", "3")))

    # Worker behaviour
    worker_id: str = field(default_factory=lambda: _env("WORKER_ID", os.environ.get("HOSTNAME", "worker-local")))
    failure_rate: float = field(default_factory=lambda: float(_env("FAILURE_RATE", "0.1")))
    pick_time_ms: int = field(default_factory=lambda: int(_env("PICK_TIME_MS", "0")))
    retry_backoff_s: int = field(default_factory=lambda: int(_env("RETRY_BACKOFF_S", "2")))
    lease_s: int = field(default_factory=lambda: int(_env("LEASE_S", "30")))
    poll_threads: int = field(default_factory=lambda: int(_env("POLL_THREADS", "4")))

    # Metrics
    metrics_namespace: str = field(default_factory=lambda: _env("METRICS_NAMESPACE", "WarehouseDispatcher"))
    metrics_flush_s: int = field(default_factory=lambda: int(_env("METRICS_FLUSH_S", "60")))
    metrics_enabled: bool = field(default_factory=lambda: _env("METRICS_ENABLED", "true").lower() == "true")


def get_settings() -> Settings:
    return Settings()
