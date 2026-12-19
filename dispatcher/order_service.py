"""Order service: turns an order into one pick task per order line.

Task IDs are deterministic ({order_id}-{line_no}), so a client retrying the
same order after a timeout produces the same task IDs and the worker ledger
drops the repeats. The order API is idempotent without an extra table.
"""
from __future__ import annotations

import json
import logging
import time
import uuid
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse
from fastapi.concurrency import run_in_threadpool
from pydantic import BaseModel, Field

from . import floor
from .aws import client, queue_url
from .config import Settings, get_settings
from .logs import new_request_id, request_id_var, setup_logging
from .metrics import Metrics

log = logging.getLogger("order_service")
STATIC = Path(__file__).parent / "static"


class OrderLine(BaseModel):
    sku: str = Field(min_length=1, max_length=64)
    qty: int = Field(ge=1, le=1000)
    location: str = Field(default="A-01-01", max_length=32)


class Order(BaseModel):
    order_id: str | None = Field(default=None, max_length=64, pattern=r"^[A-Za-z0-9_\-]+$")
    lines: list[OrderLine] = Field(min_length=1, max_length=1000)


def build_tasks(order_id: str, order: Order, request_id: str) -> list[dict]:
    return [
        {
            "task_id": f"{order_id}-{i}",
            "order_id": order_id,
            "sku": line.sku,
            "qty": line.qty,
            "location": line.location,
            "request_id": request_id,
            "created_at": time.time(),
        }
        for i, line in enumerate(order.lines)
    ]


def enqueue(sqs, url: str, tasks: list[dict], max_retries: int = 3) -> int:
    """Send tasks in batches of 10 (the SQS max). Retries only the failed entries."""
    sent = 0
    for start in range(0, len(tasks), 10):
        pending = {
            str(i): t for i, t in enumerate(tasks[start:start + 10])
        }
        for attempt in range(max_retries + 1):
            resp = sqs.send_message_batch(
                QueueUrl=url,
                Entries=[
                    {
                        "Id": k,
                        "MessageBody": json.dumps(t),
                        "MessageAttributes": {"request_id": {"DataType": "String", "StringValue": t["request_id"]}},
                    }
                    for k, t in pending.items()
                ],
            )
            for ok in resp.get("Successful", []):
                pending.pop(ok["Id"], None)
                sent += 1
            if not pending:
                break
            time.sleep(0.1 * 2 ** attempt)
        if pending:
            raise RuntimeError(f"failed to enqueue {len(pending)} tasks after retries")
    return sent


def create_app(settings: Settings | None = None) -> FastAPI:
    s = settings or get_settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        setup_logging("order-service")
        app.state.sqs = client("sqs", s)
        app.state.queue_url = queue_url(app.state.sqs, s.task_queue)
        app.state.dlq_url = queue_url(app.state.sqs, s.dlq)
        app.state.metrics = Metrics(client("cloudwatch", s), s.metrics_namespace, s.metrics_flush_s, s.metrics_enabled)
        app.state.metrics.start()
        log.info("order service started", extra={"queue_url": app.state.queue_url})
        yield
        app.state.metrics.stop()

    app = FastAPI(title="Order Service", lifespan=lifespan)

    @app.middleware("http")
    async def request_id_middleware(request: Request, call_next):
        rid = request.headers.get("x-request-id") or new_request_id()
        token = request_id_var.set(rid)
        start = time.perf_counter()
        try:
            response = await call_next(request)
            response.headers["x-request-id"] = rid
            if request.url.path not in ("/health", "/ready", "/api/state", "/"):  # keep polling noise out
                log.info("request", extra={"method": request.method, "path": request.url.path,
                                           "status": response.status_code,
                                           "duration_ms": round((time.perf_counter() - start) * 1000, 1)})
            return response
        finally:
            request_id_var.reset(token)

    @app.get("/", include_in_schema=False)
    def floor_ui():
        return FileResponse(STATIC / "index.html")

    @app.get("/api/state")
    async def state(since: float = 0.0):
        """Live snapshot for the floor UI: queue depth, DLQ, robots, recent outcomes."""
        return await run_in_threadpool(floor.snapshot, app.state.sqs, app.state.queue_url,
                                       app.state.dlq_url, since)

    @app.get("/health")
    def health():
        return {"status": "ok"}

    @app.get("/ready")
    def ready():
        try:
            app.state.sqs.get_queue_attributes(QueueUrl=app.state.queue_url, AttributeNames=["QueueArn"])
        except Exception as e:
            raise HTTPException(503, f"sqs unreachable: {e.__class__.__name__}")
        return {"status": "ready"}

    @app.post("/orders", status_code=202)
    async def create_order(order: Order):
        order_id = order.order_id or uuid.uuid4().hex[:12]
        tasks = build_tasks(order_id, order, request_id_var.get())
        try:
            sent = await run_in_threadpool(enqueue, app.state.sqs, app.state.queue_url, tasks)
        except Exception:
            log.exception("enqueue failed", extra={"order_id": order_id})
            raise HTTPException(503, "could not enqueue tasks; safe to retry with the same order_id")
        app.state.metrics.incr("TasksCreated", sent)
        log.info("order accepted", extra={"order_id": order_id, "tasks": sent})
        return {"order_id": order_id, "task_ids": [t["task_id"] for t in tasks]}

    return app


app = create_app()  # AWS calls happen in lifespan, so importing is side-effect free
