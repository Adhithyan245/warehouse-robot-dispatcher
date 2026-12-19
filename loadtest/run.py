"""Load test: push N pick tasks through the running system and reconcile.

    python -m loadtest.run --tasks 10000 --order-url http://127.0.0.1:8000 \
        --worker-urls http://127.0.0.1:8001,http://127.0.0.1:8002,http://127.0.0.1:8003

Reconciles three independent sources at the end:
  * the ledger (DynamoDB): which tasks are DONE / FAILED
  * the dead-letter queue: how many tasks gave up after max retries
  * each worker's own in-memory list of tasks it completed (/completed)
Duplicates are counted from the workers' lists, not from the ledger, so the
check does not trust the mechanism it is checking.

Inside Kubernetes, pass --worker-dns with the headless Service name instead of
--worker-urls; it is resolved again at the end, so a worker replaced mid-run
(the chaos test) is still read. A worker that died takes its in-memory list
with it: it is reported under workers_lost, and the duplicate count then
covers only the surviving workers' lists.
"""
from __future__ import annotations

import argparse
import json
import math
import os
import time
import urllib.request
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from dispatcher import infra
from dispatcher.aws import client
from dispatcher.config import get_settings
from dispatcher.floor import resolve_workers
from dispatcher.ledger import DONE, Ledger


def http_json(url: str, payload: dict | None = None, timeout: float = 30) -> dict:
    data = json.dumps(payload).encode() if payload is not None else None
    req = urllib.request.Request(url, data=data, headers={"content-type": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read())


def queue_counts(sqs, url: str) -> tuple[int, int]:
    a = sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["All"])["Attributes"]
    return int(a["ApproximateNumberOfMessages"]), int(a["ApproximateNumberOfMessagesNotVisible"])


def dlq_task_ids(sqs, url: str) -> list[str]:
    """Read every DLQ message's task_id without deleting it (it reappears after 60 s).

    DLQ depth counts messages, not tasks: when a task had two copies in flight (for
    example, a client resent its order), one copy can dead-letter while the other
    succeeds. So DLQ contents must be checked against the ledger.
    """
    ids = []
    while True:
        msgs = sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=10, WaitTimeSeconds=1,
                                   VisibilityTimeout=60).get("Messages", [])
        if not msgs:
            return ids
        ids += [json.loads(m["Body"]).get("task_id", "?") for m in msgs]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--tasks", type=int, default=10_000)
    ap.add_argument("--lines-per-order", type=int, default=100)
    ap.add_argument("--resend-fraction", type=float, default=0.05,
                    help="fraction of orders POSTed twice, simulating client retries")
    ap.add_argument("--order-url", default="http://127.0.0.1:8000")
    ap.add_argument("--worker-urls", default="http://127.0.0.1:8001,http://127.0.0.1:8002,http://127.0.0.1:8003")
    ap.add_argument("--worker-dns", default="",
                    help="resolve workers from this name (headless k8s Service) instead of --worker-urls")
    ap.add_argument("--failure-rate", type=float, default=float(os.environ.get("FAILURE_RATE", "0.1")),
                    help="the rate workers were started with; used only for the expected-DLQ estimate")
    ap.add_argument("--timeout-s", type=int, default=900)
    ap.add_argument("--no-reset", action="store_true")
    ap.add_argument("--out", default="loadtest/results")
    args = ap.parse_args()

    s = get_settings()
    sqs = client("sqs", s)
    task_url, dlq_url = sqs.get_queue_url(QueueName=s.task_queue)["QueueUrl"], sqs.get_queue_url(QueueName=s.dlq)["QueueUrl"]
    ledger = Ledger(client("dynamodb", s), s.ledger_table)

    def find_workers() -> list[str]:
        if args.worker_dns:
            return resolve_workers(args.worker_dns)
        return [u.strip() for u in args.worker_urls.split(",") if u.strip()]

    workers = find_workers()
    assert workers, "no workers found"

    if not args.no_reset:
        print("resetting queues and ledger ...")
        infra.purge(s)

    for w in workers:
        h = http_json(f"{w}/health")
        assert h["status"] == "ok", f"{w} unhealthy: {h}"
    # Workers may have run before: snapshot their lifetime counters and report only this run's delta.
    # Keyed by worker_id (the pod name in k8s), not URL: a replacement pod may reuse an IP.
    baseline, stats_before = {}, {}
    for w in workers:
        c = http_json(f"{w}/completed")
        baseline[c["worker_id"]] = len(c["task_ids"])
        stats_before[c["worker_id"]] = Counter(http_json(f"{w}/stats")["totals"])

    n_orders = math.ceil(args.tasks / args.lines_per_order)
    run_id = time.strftime("%H%M%S")
    orders = []
    remaining = args.tasks
    for i in range(n_orders):
        n = min(args.lines_per_order, remaining)
        remaining -= n
        orders.append({"order_id": f"lt{run_id}-{i:04d}",
                       "lines": [{"sku": f"SKU-{j % 500:03d}", "qty": 1 + j % 3, "location": f"A-{j % 40:02d}-{j % 7}"}
                                 for j in range(n)]})
    n_resend = int(len(orders) * args.resend_fraction)
    to_post = orders + orders[:n_resend]  # resends go after the originals

    print(f"submitting {args.tasks} tasks in {len(orders)} orders (+{n_resend} resent orders) ...")
    t0 = time.time()
    with ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(lambda o: http_json(f"{args.order_url}/orders", o, timeout=120), to_post))
    t_submitted = time.time()
    dup_messages = sum(len(o["lines"]) for o in orders[:n_resend])
    print(f"  submitted {args.tasks + dup_messages} messages in {t_submitted - t0:.1f}s")

    print("waiting for the queue to drain ...")
    quiet = 0
    while time.time() - t0 < args.timeout_s:
        vis, inflight = queue_counts(sqs, task_url)
        dlq_vis, _ = queue_counts(sqs, dlq_url)
        print(f"  t+{time.time() - t0:6.1f}s  queued={vis:6d}  in-flight/backoff={inflight:5d}  dlq={dlq_vis}")
        quiet = quiet + 1 if vis == 0 and inflight == 0 else 0
        if quiet >= 3:  # approximate counts; require three quiet readings in a row
            break
        time.sleep(2)
    else:
        print("TIMED OUT before the queue drained; results below are partial")
    t_drained = time.time()

    # --- reconcile ---------------------------------------------------------
    rows = ledger.scan_all()
    by_status = Counter(r["status"] for r in rows)
    done_ids = {r["task_id"] for r in rows if r["status"] == DONE}
    expected_ids = {f"{o['order_id']}-{j}" for o in orders for j in range(len(o["lines"]))}
    dlq_ids = dlq_task_ids(sqs, dlq_url)
    dlq_failed = {t for t in dlq_ids if t not in done_ids}   # really gave up
    dlq_stray = [t for t in dlq_ids if t in done_ids]         # extra copy of a task done elsewhere
    unaccounted = expected_ids - done_ids - dlq_failed

    # Read every worker alive now: the starting set plus any replacement pods.
    per_worker, all_completions, stats = {}, [], []
    for w in dict.fromkeys(workers + find_workers()):
        try:
            c = http_json(f"{w}/completed", timeout=10)
            totals = Counter(http_json(f"{w}/stats", timeout=10)["totals"])
        except OSError:  # gone (killed pod): its list went with it
            continue
        wid = c["worker_id"]
        ids = c["task_ids"][baseline.get(wid, 0):]
        stats.append(totals - stats_before.get(wid, Counter()))
        per_worker[wid] = len(ids)
        all_completions += ids
    lost = sorted(set(baseline) - set(per_worker))
    completion_counts = Counter(all_completions)
    duplicates = sum(c - 1 for c in completion_counts.values() if c > 1)
    dup_deliveries = sum(t.get("DuplicateDeliveries", 0) for t in stats)
    failures = sum(t.get("TaskFailures", 0) for t in stats)

    completed_at = [r["completed_at"] for r in rows if r["completed_at"]]
    last_done = max(completed_at) if completed_at else t_drained
    attempts_hist = Counter(r["attempts"] for r in rows)
    results = {
        "tasks_submitted": args.tasks,
        "duplicate_messages_injected": dup_messages,
        "workers": len(workers),
        "worker_failure_rate_configured": args.failure_rate,
        "tasks_completed": len(done_ids),
        "tasks_failed_to_dlq": len(dlq_failed),
        "tasks_dlq_expected": round(args.tasks * args.failure_rate ** s.max_receive_count, 1),
        "dlq_messages_total": len(dlq_ids),
        "dlq_messages_for_tasks_done_elsewhere": len(dlq_stray),
        "tasks_unaccounted": len(unaccounted),
        "duplicate_completions": duplicates,
        "duplicate_deliveries_suppressed": dup_deliveries,
        "worker_completions_match_ledger": set(all_completions) == done_ids,
        "workers_lost": lost,
        "pick_failures": failures,
        "observed_failure_rate": round(failures / max(1, failures + len(done_ids)), 4),
        "attempts_histogram": dict(sorted(attempts_hist.items())),
        "ledger_status_counts": dict(by_status),
        "completions_per_worker": per_worker,
        "submit_seconds": round(t_submitted - t0, 1),
        "end_to_end_seconds": round(last_done - t0, 1),
        "throughput_tasks_per_s": round(len(done_ids) / max(0.001, last_done - t0), 1),
    }

    print("\n=== RESULTS ===")
    for k, v in results.items():
        print(f"  {k:36s} {v}")
    ok = results["duplicate_completions"] == 0 and results["tasks_unaccounted"] == 0
    print("\nPASS" if ok else "\nFAIL: duplicates or lost tasks; see above")

    out = Path(args.out)
    try:
        out.mkdir(parents=True, exist_ok=True)
        path = out / f"loadtest-{time.strftime('%Y%m%d-%H%M%S')}.json"
        path.write_text(json.dumps(results, indent=2))
        print(f"saved {path}")
    except OSError as e:  # e.g. a read-only container filesystem; the results are printed above
        print(f"could not save results: {e}")
    print("RESULTS_JSON " + json.dumps(results))
    raise SystemExit(0 if ok else 1)


if __name__ == "__main__":
    main()
