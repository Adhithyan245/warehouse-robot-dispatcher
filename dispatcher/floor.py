"""Read-only snapshot of the whole system for the warehouse floor UI.

Combines SQS queue depth with each robot worker's /feed (health, exact
counters, recent outcomes). Workers are found either from WORKER_URLS
(comma-separated, used by the no-Docker launcher) or by resolving
WORKER_DNS: in Docker Compose the service name "worker" resolves to the IP
of every replica (in Kubernetes, a headless Service does the same), so
scaling workers needs no configuration.
"""
from __future__ import annotations

import json
import os
import socket
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor

_pool = ThreadPoolExecutor(max_workers=16, thread_name_prefix="floor")


def discover_workers() -> list[str]:
    explicit = os.environ.get("WORKER_URLS", "")
    if explicit.strip():
        return [u.strip().rstrip("/") for u in explicit.split(",") if u.strip()]
    host = os.environ.get("WORKER_DNS", "")
    if not host:
        return []
    return resolve_workers(host, int(os.environ.get("WORKER_PORT", "8000")))


def resolve_workers(host: str, port: int = 8000) -> list[str]:
    """One URL per address the name resolves to (a Compose service or a headless k8s Service)."""
    try:
        ips = sorted({info[4][0] for info in socket.getaddrinfo(host, port, proto=socket.IPPROTO_TCP)})
    except socket.gaierror:
        return []
    return [f"http://{ip}:{port}" for ip in ips]


def _fetch_feed(url: str, since: float, timeout: float) -> dict:
    try:
        with urllib.request.urlopen(f"{url}/feed?since={since}", timeout=timeout) as r:
            feed = json.loads(r.read())
        feed["url"] = url
        return feed
    except Exception as e:  # a dead robot must not break the dashboard
        return {"url": url, "worker_id": url, "healthy": False, "error": e.__class__.__name__,
                "totals": {}, "events": []}


def queue_counts(sqs, url: str) -> tuple[int, int]:
    a = sqs.get_queue_attributes(QueueUrl=url, AttributeNames=[
        "ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible"])["Attributes"]
    return int(a["ApproximateNumberOfMessages"]), int(a["ApproximateNumberOfMessagesNotVisible"])


def snapshot(sqs, task_url: str, dlq_url: str, since: float, worker_urls: list[str] | None = None,
             timeout: float = 1.5, max_events: int = 400) -> dict:
    urls = discover_workers() if worker_urls is None else worker_urls
    feeds = list(_pool.map(lambda u: _fetch_feed(u, since, timeout), urls))
    visible, in_flight = queue_counts(sqs, task_url)
    # Count hidden DLQ messages too: nothing consumes the DLQ, so a hidden message only
    # means someone is inspecting it, and it is still dead-lettered.
    dlq = sum(queue_counts(sqs, dlq_url))
    events = sorted((e for f in feeds for e in f.pop("events", [])), key=lambda e: e["ts"])[-max_events:]
    totals: dict[str, int] = {}
    for f in feeds:
        for k, v in f.get("totals", {}).items():
            totals[k] = totals.get(k, 0) + v
    return {
        "mode": "live",
        "ts": time.time(),
        "queue": {"visible": visible, "in_flight": in_flight},
        "dlq": dlq,
        "totals": totals,
        "workers": sorted(feeds, key=lambda f: str(f.get("worker_id"))),
        "events": events,
    }
