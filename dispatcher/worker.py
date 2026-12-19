"""Robot worker: pulls pick tasks from SQS and "completes" them.

Per message:
  1. claim the task in the ledger (conditional write)
       already DONE        -> duplicate delivery: delete message, count it
       held by live lease  -> another robot is on it: back off, leave message
  2. simulate the pick (fails with probability FAILURE_RATE)
       failure -> release claim, delay redelivery with exponential backoff.
                  The message is NOT deleted, so SQS counts the receive and
                  moves it to the DLQ after MAX_RECEIVE_COUNT attempts.
  3. mark DONE in the ledger, then delete the message.

The order matters: DONE is written before the delete. A crash between the two
causes a redelivery, which step 1 recognises as a duplicate. The reverse
order could lose a task.
"""
from __future__ import annotations

import json
import logging
import random
import threading
import time
from collections import deque
from contextlib import asynccontextmanager

from botocore.exceptions import ClientError
from fastapi import FastAPI, Response

from .aws import client, queue_url
from .config import Settings, get_settings
from .ledger import ClaimOutcome, Ledger
from .logs import request_id_var, setup_logging
from .metrics import Metrics

log = logging.getLogger("worker")


class PickFailed(Exception):
    pass


class Robot:
    """Stand-in for real hardware: takes pick_time_ms and fails at failure_rate."""

    def __init__(self, failure_rate: float, pick_time_ms: int = 0, rng: random.Random | None = None):
        self.failure_rate = failure_rate
        self.pick_time_ms = pick_time_ms
        self.rng = rng or random.Random()

    def pick(self, task: dict) -> None:
        if self.pick_time_ms:
            time.sleep(self.pick_time_ms / 1000)
        if self.rng.random() < self.failure_rate:
            raise PickFailed(f"gripper missed {task['sku']} at {task['location']}")


class Worker:
    def __init__(self, s: Settings, sqs, ledger: Ledger, metrics: Metrics, robot: Robot, url: str):
        self.s, self.sqs, self.ledger, self.metrics, self.robot, self.url = s, sqs, ledger, metrics, robot, url
        self.completed_ids: list[str] = []
        self._completed_lock = threading.Lock()
        self.stop_event = threading.Event()
        self.last_poll: dict[str, float] = {}
        # Recent outcomes for the floor UI. Bounded, so memory stays flat under load.
        self.events: deque[dict] = deque(maxlen=500)
        self._events_lock = threading.Lock()

    def _event(self, outcome: str, task: dict, attempt: int, **extra) -> None:
        with self._events_lock:
            self.events.append({
                "ts": time.time(), "worker_id": self.s.worker_id, "outcome": outcome,
                "task_id": task.get("task_id"), "location": task.get("location"), "sku": task.get("sku"),
                "attempt": attempt, "request_id": task.get("request_id"), **extra,
            })

    def events_since(self, since: float) -> list[dict]:
        with self._events_lock:
            return [e for e in self.events if e["ts"] > since]

    # -- one message -------------------------------------------------------
    def handle(self, msg: dict) -> str:
        """Process one SQS message. Returns an outcome label; deletes when finished."""
        receive_count = int(msg.get("Attributes", {}).get("ApproximateReceiveCount", "1"))
        try:
            task = json.loads(msg["Body"])
            task_id = task["task_id"]
        except (ValueError, KeyError):
            # Poison message: leave it; SQS dead-letters it after max receives.
            log.error("malformed message", extra={"message_id": msg.get("MessageId")})
            self.metrics.incr("TaskFailures")
            return "malformed"

        token = request_id_var.set(task.get("request_id", "-"))
        try:
            claim = self.ledger.claim(task_id, self.s.worker_id, self.s.lease_s, meta={"order_id": task.get("order_id", "")})
            if claim.outcome is ClaimOutcome.ALREADY_DONE:
                self._delete(msg)
                self.metrics.incr("DuplicateDeliveries")
                log.info("duplicate delivery dropped", extra={"task_id": task_id, "receive_count": receive_count})
                self._event("duplicate", task, receive_count)
                return "duplicate"
            if claim.outcome is ClaimOutcome.HELD:
                self._delay(msg, self.s.retry_backoff_s)
                log.info("task held by another worker", extra={"task_id": task_id})
                return "held"

            start = time.perf_counter()
            try:
                self.robot.pick(task)
            except PickFailed as e:
                self.ledger.release_failed(task_id, self.s.worker_id)
                backoff = min(self.s.retry_backoff_s * 2 ** (receive_count - 1), 900)
                self._delay(msg, backoff)
                self.metrics.incr("TaskFailures")
                final = receive_count >= self.s.max_receive_count
                log.warning("pick failed", extra={"task_id": task_id, "attempt": receive_count,
                                                  "error": str(e), "retry_in_s": None if final else backoff,
                                                  "dead_letter_next": final})
                self._event("failed", task, receive_count, dead_letter_next=final)
                return "failed"
            self.metrics.observe_latency_ms((time.perf_counter() - start) * 1000)

            if not self.ledger.complete(task_id, self.s.worker_id):
                # Lease expired mid-pick and another worker took over; let it finish.
                log.warning("lease lost before completion", extra={"task_id": task_id})
                return "lease_lost"
            self._delete(msg)
            with self._completed_lock:
                self.completed_ids.append(task_id)
            self.metrics.incr("TasksCompleted")
            log.info("task completed", extra={"task_id": task_id, "attempt": receive_count})
            self._event("completed", task, receive_count)
            return "completed"
        finally:
            request_id_var.reset(token)

    def _delete(self, msg: dict) -> None:
        try:
            self.sqs.delete_message(QueueUrl=self.url, ReceiptHandle=msg["ReceiptHandle"])
        except ClientError as e:
            if e.response["Error"]["Code"] != "ReceiptHandleIsInvalid":
                raise
            # Our visibility timeout ran out while we worked, and SQS handed the message
            # to someone else, so this receipt is stale. Safe to ignore: the ledger already
            # holds the outcome, and the redelivered copy is dropped as a duplicate.
            self.metrics.incr("StaleReceipts")
            log.warning("stale receipt handle on delete; redelivered copy will be deduplicated",
                        extra={"message_id": msg.get("MessageId")})

    def _delay(self, msg: dict, seconds: int) -> None:
        self.sqs.change_message_visibility(QueueUrl=self.url, ReceiptHandle=msg["ReceiptHandle"],
                                           VisibilityTimeout=int(seconds))

    # -- polling loop ------------------------------------------------------
    def poll_once(self, wait_s: int = 20) -> int:
        resp = self.sqs.receive_message(
            QueueUrl=self.url, MaxNumberOfMessages=10, WaitTimeSeconds=wait_s,
            AttributeNames=["ApproximateReceiveCount"], MessageAttributeNames=["All"],
        )
        msgs = resp.get("Messages", [])
        for m in msgs:
            try:
                self.handle(m)
            except Exception:
                # Unexpected error (e.g. DynamoDB down): leave the message for redelivery.
                log.exception("unexpected error handling message")
        return len(msgs)

    def run_loop(self, name: str) -> None:
        while not self.stop_event.is_set():
            self.last_poll[name] = time.time()
            try:
                self.poll_once()
            except Exception:
                log.exception("poll failed; backing off")
                self.stop_event.wait(2)

    def healthy(self, max_age_s: float = 60) -> bool:
        now = time.time()
        return bool(self.last_poll) and all(now - t < max_age_s for t in self.last_poll.values())


def create_app(settings: Settings | None = None) -> FastAPI:
    s = settings or get_settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        setup_logging("robot-worker")
        sqs = client("sqs", s)
        metrics = Metrics(client("cloudwatch", s), s.metrics_namespace, s.metrics_flush_s, s.metrics_enabled)
        worker = Worker(s, sqs, Ledger(client("dynamodb", s), s.ledger_table), metrics,
                        Robot(s.failure_rate, s.pick_time_ms), queue_url(sqs, s.task_queue))
        app.state.worker = worker
        metrics.start()
        threads = [threading.Thread(target=worker.run_loop, args=(f"poller-{i}",), daemon=True)
                   for i in range(s.poll_threads)]
        for t in threads:
            t.start()
        log.info("worker started", extra={"worker_id": s.worker_id, "failure_rate": s.failure_rate,
                                          "poll_threads": s.poll_threads})
        yield
        worker.stop_event.set()  # graceful: pollers finish their current batch
        for t in threads:
            t.join(timeout=25)
        metrics.stop()
        log.info("worker stopped")

    app = FastAPI(title="Robot Worker", lifespan=lifespan)

    @app.get("/health")
    def health(response: Response):
        ok = app.state.worker.healthy()
        if not ok:
            response.status_code = 503
        return {"status": "ok" if ok else "stalled", "worker_id": s.worker_id}

    @app.get("/stats")
    def stats():
        w = app.state.worker
        return {"worker_id": s.worker_id, "completed": len(w.completed_ids), "totals": dict(w.metrics.totals)}

    @app.get("/feed")
    def feed(since: float = 0.0):
        """Everything the floor UI needs from one robot, in one call."""
        w = app.state.worker
        return {"worker_id": s.worker_id, "healthy": w.healthy(), "failure_rate": s.failure_rate,
                "totals": dict(w.metrics.totals), "events": w.events_since(since)}

    @app.get("/completed")
    def completed():
        return {"worker_id": s.worker_id, "task_ids": list(app.state.worker.completed_ids)}

    return app


app = create_app()
