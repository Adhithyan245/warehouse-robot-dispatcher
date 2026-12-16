import json
import random

from dispatcher.ledger import DONE, Ledger
from dispatcher.metrics import Metrics
from dispatcher.worker import Robot, Worker


def make_worker(aws, settings, failure_rate=0.0, worker_id=None):
    s = settings if worker_id is None else type(settings)(**{**settings.__dict__, "worker_id": worker_id})
    return Worker(s, aws["sqs"], Ledger(aws["ddb"], s.ledger_table),
                  Metrics(aws["cw"], "Test", enabled=False),
                  Robot(failure_rate, rng=random.Random(42)), aws["task_url"])


def send(aws, task_id="o1-0", body=None):
    body = body if body is not None else json.dumps(
        {"task_id": task_id, "order_id": "o1", "sku": "SKU1", "qty": 1, "location": "A", "request_id": "req-1"})
    aws["sqs"].send_message(QueueUrl=aws["task_url"], MessageBody=body)


def receive(aws, url_key="task_url"):
    return aws["sqs"].receive_message(QueueUrl=aws[url_key], MaxNumberOfMessages=10, WaitTimeSeconds=2,  # moto needs >1 to rescan
                                      AttributeNames=["ApproximateReceiveCount"]).get("Messages", [])


def depth(aws, url_key):
    attrs = aws["sqs"].get_queue_attributes(QueueUrl=aws[url_key], AttributeNames=["All"])["Attributes"]
    return int(attrs["ApproximateNumberOfMessages"]) + int(attrs["ApproximateNumberOfMessagesNotVisible"])


def test_success_marks_done_and_deletes_message(aws, settings):
    w = make_worker(aws, settings)
    send(aws)
    [msg] = receive(aws)
    assert w.handle(msg) == "completed"
    assert w.ledger.get("o1-0")["status"] == DONE
    assert depth(aws, "task_url") == 0
    assert w.completed_ids == ["o1-0"]


def test_duplicate_delivery_is_dropped_not_redone(aws, settings):
    w1, w2 = make_worker(aws, settings), make_worker(aws, settings, worker_id="w2")
    send(aws)
    send(aws)  # the same task delivered twice (at-least-once)
    msgs = receive(aws)
    assert len(msgs) == 2
    assert w1.handle(msgs[0]) == "completed"
    assert w2.handle(msgs[1]) == "duplicate"
    assert w1.completed_ids + w2.completed_ids == ["o1-0"]
    assert w2.metrics.totals["DuplicateDeliveries"] == 1


def test_failure_keeps_message_for_retry(aws, settings):
    w = make_worker(aws, settings, failure_rate=1.0)
    send(aws)
    [msg] = receive(aws)
    assert w.handle(msg) == "failed"
    assert w.ledger.get("o1-0")["status"] == "FAILED"
    assert depth(aws, "task_url") == 1  # still queued; backoff=0 so visible again


def test_repeated_failures_end_in_dead_letter_queue(aws, settings):
    w = make_worker(aws, settings, failure_rate=1.0)
    send(aws)
    for _ in range(settings.max_receive_count):
        [msg] = receive(aws)
        assert w.handle(msg) == "failed"
    # The next receive makes SQS redrive the message to the DLQ.
    assert receive(aws) == []
    assert depth(aws, "dlq_url") == 1


def test_retry_after_failure_succeeds(aws, settings):
    failing, healthy = make_worker(aws, settings, failure_rate=1.0), make_worker(aws, settings, worker_id="w2")
    send(aws)
    [msg] = receive(aws)
    assert failing.handle(msg) == "failed"
    [msg] = receive(aws)
    assert healthy.handle(msg) == "completed"
    assert healthy.ledger.get("o1-0")["attempts"] == 2


def test_malformed_message_is_left_for_dlq(aws, settings):
    w = make_worker(aws, settings)
    send(aws, body="not json")
    [msg] = receive(aws)
    assert w.handle(msg) == "malformed"
    assert depth(aws, "task_url") == 1


def test_poll_once_processes_a_batch(aws, settings):
    w = make_worker(aws, settings)
    for i in range(10):
        send(aws, task_id=f"o1-{i}")
    assert w.poll_once(wait_s=0) == 10
    assert sorted(w.completed_ids) == sorted(f"o1-{i}" for i in range(10))


def test_stale_receipt_on_delete_is_not_an_error(aws, settings):
    # Simulates: our visibility timeout expired mid-pick and SQS re-issued the message,
    # so our receipt handle is no longer valid when we try to delete.
    w = make_worker(aws, settings)
    send(aws)
    [msg] = receive(aws)
    stale = {**msg, "ReceiptHandle": "stale-handle"}
    assert w.handle(stale) == "completed"
    assert w.ledger.get("o1-0")["status"] == DONE
    assert w.metrics.totals["StaleReceipts"] == 1


def test_outcomes_are_recorded_for_the_floor_feed(aws, settings):
    w = make_worker(aws, settings)
    send(aws, task_id="o1-0")
    send(aws, task_id="o1-0")  # duplicate copy
    msgs = receive(aws)
    assert [w.handle(m) for m in msgs] == ["completed", "duplicate"]
    events = w.events_since(0)
    assert [e["outcome"] for e in events] == ["completed", "duplicate"]
    assert events[0]["task_id"] == "o1-0" and events[0]["location"] == "A" and events[0]["request_id"] == "req-1"
    assert w.events_since(events[-1]["ts"]) == []


def test_final_failure_is_flagged_for_dead_letter(aws, settings):
    w = make_worker(aws, settings, failure_rate=1.0)
    send(aws)
    for _ in range(settings.max_receive_count):
        [msg] = receive(aws)
        w.handle(msg)
    flags = [e["dead_letter_next"] for e in w.events_since(0)]
    assert flags == [False, False, True]
