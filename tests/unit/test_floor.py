from fastapi.testclient import TestClient

from dispatcher import floor
from dispatcher.order_service import create_app


def test_floor_page_is_served(aws, settings):
    with TestClient(create_app(settings)) as c:
        r = c.get("/")
    assert r.status_code == 200
    assert "text/html" in r.headers["content-type"]
    assert "Warehouse Dispatcher" in r.text


def test_state_reports_queue_depth_and_dlq(aws, settings, monkeypatch):
    monkeypatch.setattr(floor, "discover_workers", lambda: [])
    for i in range(3):
        aws["sqs"].send_message(QueueUrl=aws["task_url"], MessageBody=f'{{"task_id": "t{i}"}}')
    with TestClient(create_app(settings)) as c:
        s = c.get("/api/state").json()
    assert s["mode"] == "live"
    assert s["queue"] == {"visible": 3, "in_flight": 0}
    assert s["dlq"] == 0 and s["workers"] == [] and s["events"] == []


def test_unreachable_worker_is_reported_unhealthy_not_an_error(aws, settings):
    snap = floor.snapshot(aws["sqs"], aws["task_url"], aws["dlq_url"], 0,
                          worker_urls=["http://127.0.0.1:9"], timeout=0.5)
    [w] = snap["workers"]
    assert w["healthy"] is False and "error" in w


def test_worker_urls_env_takes_priority(monkeypatch):
    monkeypatch.setenv("WORKER_URLS", "http://a:1/, http://b:2")
    monkeypatch.setenv("WORKER_DNS", "ignored")
    assert floor.discover_workers() == ["http://a:1", "http://b:2"]


def test_no_discovery_configured_means_no_workers(monkeypatch):
    monkeypatch.delenv("WORKER_URLS", raising=False)
    monkeypatch.delenv("WORKER_DNS", raising=False)
    assert floor.discover_workers() == []


def test_dlq_count_includes_messages_being_inspected(aws, settings):
    aws["sqs"].send_message(QueueUrl=aws["dlq_url"], MessageBody="{}")
    aws["sqs"].receive_message(QueueUrl=aws["dlq_url"], VisibilityTimeout=60, WaitTimeSeconds=0)  # someone looks at it
    snap = floor.snapshot(aws["sqs"], aws["task_url"], aws["dlq_url"], 0, worker_urls=[])
    assert snap["dlq"] == 1


def test_worker_dns_gives_one_url_per_address(monkeypatch):
    # A headless k8s Service (or a Compose service) resolves to every replica.
    monkeypatch.delenv("WORKER_URLS", raising=False)
    monkeypatch.setenv("WORKER_DNS", "worker.dispatcher.svc.cluster.local")
    monkeypatch.setenv("WORKER_PORT", "8000")
    answers = [(2, 1, 6, "", ("10.0.0.7", 8000)), (2, 1, 6, "", ("10.0.0.5", 8000)),
               (2, 1, 6, "", ("10.0.0.7", 8000))]
    monkeypatch.setattr(floor.socket, "getaddrinfo", lambda host, port, proto=0: answers)
    assert floor.discover_workers() == ["http://10.0.0.5:8000", "http://10.0.0.7:8000"]


def test_unresolvable_worker_dns_means_no_workers():
    assert floor.resolve_workers("no-such-host.invalid") == []
