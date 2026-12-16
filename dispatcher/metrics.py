"""Batched CloudWatch custom metrics.

Counters live in memory and are flushed with one PutMetricData call per
interval (default 60 s) instead of one call per task. At 3 workers that is
~130k API calls/month, well under the 1M free-tier requests. Metrics carry
no per-worker dimension on purpose: each dimension value is a separate
billable custom metric, and the free tier allows 10.
"""
from __future__ import annotations

import logging
import threading
from collections import Counter

log = logging.getLogger(__name__)


class Metrics:
    def __init__(self, cw_client, namespace: str, flush_s: int = 60, enabled: bool = True):
        self.cw = cw_client
        self.namespace = namespace
        self.flush_s = flush_s
        self.enabled = enabled
        self._lock = threading.Lock()
        self._counts: Counter[str] = Counter()
        self._latency: list[float] = []
        self.totals: Counter[str] = Counter()  # lifetime, for /stats
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def incr(self, name: str, n: int = 1) -> None:
        with self._lock:
            self._counts[name] += n
            self.totals[name] += n

    def observe_latency_ms(self, ms: float) -> None:
        with self._lock:
            self._latency.append(ms)

    def _drain(self) -> list[dict]:
        with self._lock:
            counts, self._counts = self._counts, Counter()
            lat, self._latency = self._latency, []
        data = [{"MetricName": k, "Value": float(v), "Unit": "Count"} for k, v in counts.items() if v]
        if lat:
            data.append({
                "MetricName": "PickLatencyMs", "Unit": "Milliseconds",
                "StatisticValues": {"SampleCount": float(len(lat)), "Sum": sum(lat), "Minimum": min(lat), "Maximum": max(lat)},
            })
        return data

    def flush(self) -> None:
        data = self._drain()
        if not data or not self.enabled:
            return
        try:
            for i in range(0, len(data), 1000):  # API limit per call
                self.cw.put_metric_data(Namespace=self.namespace, MetricData=data[i:i + 1000])
        except Exception:  # metrics must never take down the worker
            log.exception("metrics flush failed")

    def start(self) -> None:
        def loop():
            while not self._stop.wait(self.flush_s):
                self.flush()
        self._thread = threading.Thread(target=loop, name="metrics", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        self.flush()
