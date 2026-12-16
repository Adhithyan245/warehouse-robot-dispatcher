"""Integration tests against a running stack (docker compose, or the no-Docker
local mode described in the README). Enable with RUN_INTEGRATION=1.

These use real DynamoDB semantics (LocalStack / DynamoDB Local), which is why
the concurrent-claim race test lives here and not in the moto unit tests.
"""
import json
import os
import threading
import time
import urllib.request
import uuid

import pytest

from dispatcher.aws import client
from dispatcher.config import get_settings
from dispatcher.ledger import DONE, ClaimOutcome, Ledger

pytestmark = pytest.mark.integration

ORDER_URL = os.environ.get("ORDER_URL", "http://localhost:8000")


def post(url, payload, headers=None):
    req = urllib.request.Request(url, data=json.dumps(payload).encode(),
                                 headers={"content-type": "application/json", **(headers or {})})
    with urllib.request.urlopen(req, timeout=30) as r:
        return r.status, dict(r.headers), json.loads(r.read())


@pytest.fixture(scope="module")
def ledger():
    s = get_settings()
    return Ledger(client("dynamodb", s), s.ledger_table)


def wait_done(ledger, task_ids, timeout=120):
    deadline = time.time() + timeout
    while time.time() < deadline:
        rows = {t: ledger.get(t) for t in task_ids}
        if all(r and r["status"] == DONE for r in rows.values()):
            return rows
        time.sleep(1)
    raise AssertionError(f"not done in {timeout}s: {[t for t, r in rows.items() if not r or r['status'] != DONE]}")


def test_concurrent_claims_have_exactly_one_winner(ledger):
    task_id = f"race-{uuid.uuid4().hex[:8]}"
    results, barrier = [], threading.Barrier(20)

    def racer(i):
        barrier.wait()
        results.append(ledger.claim(task_id, f"racer{i}", 30).outcome)

    threads = [threading.Thread(target=racer, args=(i,)) for i in range(20)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert results.count(ClaimOutcome.CLAIMED) == 1


def test_order_flows_to_completion_with_request_id(ledger):
    order_id = f"it-{uuid.uuid4().hex[:8]}"
    status, headers, body = post(f"{ORDER_URL}/orders",
                                 {"order_id": order_id, "lines": [{"sku": f"S{i}", "qty": 1} for i in range(30)]},
                                 headers={"x-request-id": "it-trace"})
    assert status == 202
    assert headers.get("x-request-id") == "it-trace"
    rows = wait_done(ledger, body["task_ids"])
    assert len(rows) == 30


def test_resubmitted_order_is_not_done_twice(ledger):
    order_id = f"it-{uuid.uuid4().hex[:8]}"
    order = {"order_id": order_id, "lines": [{"sku": "S", "qty": 1}] * 5}
    _, _, first = post(f"{ORDER_URL}/orders", order)
    _, _, second = post(f"{ORDER_URL}/orders", order)  # client retry
    assert first["task_ids"] == second["task_ids"]
    rows = wait_done(ledger, first["task_ids"])
    time.sleep(3)  # let the duplicate messages be consumed too
    for t in first["task_ids"]:
        assert ledger.get(t)["status"] == DONE
    assert len(rows) == 5
