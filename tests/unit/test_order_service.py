import json
import logging

from fastapi.testclient import TestClient

from dispatcher.logs import JsonFormatter, request_id_var
from dispatcher.order_service import Order, build_tasks, create_app


def test_task_ids_are_deterministic():
    order = Order(order_id="o1", lines=[{"sku": "A", "qty": 1}, {"sku": "B", "qty": 2}])
    a = build_tasks("o1", order, "r1")
    b = build_tasks("o1", order, "r2")
    assert [t["task_id"] for t in a] == [t["task_id"] for t in b] == ["o1-0", "o1-1"]


def test_post_order_enqueues_one_task_per_line(aws, settings):
    with TestClient(create_app(settings)) as c:
        r = c.post("/orders", json={"order_id": "o42", "lines": [{"sku": f"S{i}", "qty": 1} for i in range(25)]},
                   headers={"x-request-id": "trace-me"})
    assert r.status_code == 202
    assert r.headers["x-request-id"] == "trace-me"
    assert len(r.json()["task_ids"]) == 25

    bodies = []
    while True:
        msgs = aws["sqs"].receive_message(QueueUrl=aws["task_url"], MaxNumberOfMessages=10, WaitTimeSeconds=0).get("Messages", [])
        if not msgs:
            break
        bodies += [json.loads(m["Body"]) for m in msgs]
    assert len(bodies) == 25
    assert {b["request_id"] for b in bodies} == {"trace-me"}  # request ID propagated into the queue


def test_invalid_order_is_rejected(aws, settings):
    with TestClient(create_app(settings)) as c:
        assert c.post("/orders", json={"lines": []}).status_code == 422
        assert c.post("/orders", json={"lines": [{"sku": "A", "qty": 0}]}).status_code == 422
        assert c.post("/orders", json={"order_id": "bad id!", "lines": [{"sku": "A", "qty": 1}]}).status_code == 422


def test_health_and_ready(aws, settings):
    with TestClient(create_app(settings)) as c:
        assert c.get("/health").json() == {"status": "ok"}
        assert c.get("/ready").status_code == 200


def test_json_log_line_carries_request_id():
    rec = logging.LogRecord("x", logging.INFO, "f", 1, "hello", (), None)
    rec.task_id = "o1-0"
    token = request_id_var.set("abc123")
    try:
        line = json.loads(JsonFormatter("svc").format(rec))
    finally:
        request_id_var.reset(token)
    assert line["request_id"] == "abc123" and line["task_id"] == "o1-0" and line["msg"] == "hello"
