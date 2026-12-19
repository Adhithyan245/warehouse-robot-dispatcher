# Warehouse Robot Task Dispatcher

An order service turns warehouse orders into pick tasks on Amazon SQS. A fleet of
robot workers pulls tasks, "picks" them (failing at a configurable rate), and
retries with backoff. Tasks that keep failing land in a dead-letter queue. A
DynamoDB ledger guarantees that no task is completed twice, even though SQS
delivers at least once.

Python · FastAPI · Docker · Amazon SQS · DynamoDB · CloudWatch · LocalStack · pytest · GitHub Actions

![Live warehouse floor during a 10,000-task run](docs/floor-live.png)

## The warehouse floor (UI)

The order service serves a live floor view at **http://localhost:8000**. It isn't a mock-up:
it shows the running system.

- **Inbound dock:** the real SQS queue depth, drawn as stacked crates. Above, mid-run, 6,618
  tasks are queued.
- **Racks and robots:** one robot per worker process. Each task's `location` maps to a rack
  bay. A robot drives to the bay, scans it, then either carries a green tote to **pack-out**
  or flashes red for a missed pick. On the third miss, the crate flies into the
  **dead-letter** bin.
- **Ledger gate:** duplicate deliveries that the DynamoDB ledger blocked appear as violet pop-ups.
- **Sidebar:** exact counters, throughput computed from server timestamps, robot health, and
  an event log with request IDs.

Real throughput (hundreds of picks per second) is far too fast to animate trip by trip, so
**counters are exact, and the robots replay a sample of real events**: a "×60" badge means
one drawn trip stands for 60 real picks. The page states this in its footer.

**Simulation mode.** If the page can't reach the API (opened as a file, or hosted statically),
it runs the dispatcher's rules in the browser: 10% misses, retry with exponential backoff,
dead-letter after 3 receives, client re-sends blocked by a ledger. A badge always shows
**LIVE** or **SIMULATION**. Add `?demo` to the URL to force it.

![Simulation mode](docs/floor-sim.png)

How it's wired: each worker keeps its last 500 outcomes in memory and serves them at `/feed`.
The order service's `/api/state` combines those with SQS queue depth. In Docker Compose it
finds the worker replicas by resolving the service name `worker` (Docker DNS returns every
replica), so `--scale worker=5` needs no configuration. The page is one HTML file with
no build step and no external dependencies.

## Architecture

```mermaid
flowchart LR
    C[Client] -- "POST /orders<br/>x-request-id" --> OS[Order service<br/>FastAPI]
    OS -- "SendMessageBatch<br/>1 task per line" --> Q[(SQS: pick-tasks<br/>visibility timeout 30s)]
    Q -- "long poll, 10 msgs" --> W1[Robot worker 1]
    Q --> W2[Robot worker 2]
    Q --> W3[Robot worker N]
    W1 & W2 & W3 -- "claim / complete<br/>conditional writes" --> L[(DynamoDB<br/>task-ledger)]
    W1 & W2 & W3 -. "failed pick: ChangeMessageVisibility<br/>(backoff 2s, 4s)" .-> Q
    Q -- "after 3 receives<br/>(RedrivePolicy)" --> DLQ[(SQS: pick-tasks-dlq)]
    OS & W1 & W2 & W3 -- "PutMetricData every 60s" --> CW[CloudWatch metrics<br/>+ dashboard]
    Q -. "built-in queue depth" .-> CW
```

### Lifecycle of one task

```
order line ──► SQS message ──► worker receives (receive count n)
                                   │
                         ledger.claim(task_id)  ── conditional write
                     ┌─────────────┼──────────────────┐
                 ALREADY_DONE   CLAIMED              HELD (live lease elsewhere)
                 delete msg,      │                  back off, leave message
                 count duplicate  ▼
                              robot.pick()
                        ┌─────────┴─────────┐
                     success              failure
               ledger.complete()     ledger.release_failed()
               then delete msg       visibility = 2s·2^(n-1), keep msg
                                     (n = 3 → SQS moves it to the DLQ)
```

## Design decisions

| Decision | Why | Trade-off |
|---|---|---|
| **SQS standard queue** (not FIFO) | Near-unlimited throughput. Per-task ordering doesn't matter for picks. | At-least-once delivery, so duplicates must be handled (see the next row). |
| **DynamoDB ledger with conditional writes** | Delivery is at-least-once, so idempotency has to live in the consumer. A conditional `UpdateItem` is atomic: of any number of racing workers, exactly one wins. | One extra DynamoDB round trip per state change. |
| **Claim → pick → complete, with a lease** | Checking only at the end would still let two robots *physically pick* the same item. Claiming first stops the second robot before it moves. The lease means a crashed robot can't strand a task. | The lease must be longer than the slowest pick (see Limits). |
| **Write DONE before deleting the message** | A crash between the two causes a redelivery, which the ledger recognises as a duplicate. The reverse order could lose a task. | Redeliveries after a crash cost one wasted receive. |
| **Retries done by SQS itself** (`ChangeMessageVisibility` + `RedrivePolicy maxReceiveCount=3`) | No retry state to store or get wrong. Poison messages (bad JSON) also end up in the DLQ instead of looping forever. | Backoff is capped by the visibility API. The receive count includes "held" deliveries. |
| **Deterministic task IDs** (`{order_id}-{line}`) | A client retrying `POST /orders` produces the same task IDs, so the ledger also deduplicates producer retries, with no extra table. | A client must reuse its `order_id` to benefit. |
| **Request ID in a contextvar, copied into each SQS message** | One `request_id` appears in every JSON log line, from the HTTP call through to the worker that picked the item. | — |
| **Batched metrics, no per-worker dimension** | One `PutMetricData` per minute per process keeps usage well under the free tier. Each dimension value would count as a separate billable metric. | No per-robot breakdown in CloudWatch (it's in the logs and on `/stats`). |
| **`/health` vs `/ready`** | Liveness (the process works, and the polling threads aren't stalled) is kept separate from readiness (SQS is reachable), the way ECS and Kubernetes use them. | — |
| **boto3 script for infrastructure, not Terraform** | One language, and the same script runs against LocalStack and AWS. `infra down` deletes everything. | No plan/diff and no state file. Fine for 4 resources, not for a real platform. |

## Repository layout

```
dispatcher/
  config.py         all settings from environment variables
  logs.py           JSON log formatter + request-ID contextvar
  aws.py            boto3 client factory (LocalStack or AWS)
  ledger.py         idempotency state machine on DynamoDB
  metrics.py        batched CloudWatch metrics
  order_service.py  FastAPI: POST /orders, /health, /ready, the floor UI (/ and /api/state)
  worker.py         FastAPI + poller threads: /health, /stats, /completed, /feed
  floor.py          finds workers and builds the /api/state snapshot
  static/index.html the warehouse floor UI (canvas, no build step)
  infra.py          up | down | status | purge
loadtest/run.py     10k-task load test with reconciliation
infra/terraform/    queues, ledger, DLQ alarm, least-privilege IAM policy (AWS or LocalStack)
k8s/                kind cluster, LocalStack, services, load-test Job
tests/unit/         moto-based, no Docker needed
tests/integration/  against the running stack (real DynamoDB semantics)
scripts/            local_stack.py (no-Docker mode), chaos_test.sh, CI helpers
```

## Running it

### Option A: Docker Compose + LocalStack (main path)

```bash
docker compose up --build -d            # LocalStack, bootstrap, order service, 3 workers
open http://localhost:8000              # the warehouse floor
curl -X POST localhost:8000/orders -H 'content-type: application/json' \
     -d '{"order_id":"demo1","lines":[{"sku":"BOX-1","qty":2},{"sku":"TAPE-7","qty":1}]}'
docker compose logs -f worker           # JSON logs; filter by request_id
docker compose up -d --scale worker=5   # more robots
```

Knobs (environment variables): `FAILURE_RATE` (0.1), `WORKERS` (3), `POLL_THREADS` (4),
`VISIBILITY_TIMEOUT_S` (30), `MAX_RECEIVE_COUNT` (3), `RETRY_BACKOFF_S` (2), `PICK_TIME_MS` (0).

> The LocalStack image is pinned (`LOCALSTACK_VERSION`, default `4.0`). Newer LocalStack
> releases may require a (free) auth token; set `LOCALSTACK_AUTH_TOKEN` if you move the pin.

### Option B: no Docker (local processes)

When Docker isn't available (for example, WSL2 or virtualization is disabled), run the same
code as plain processes (needs Java 17+). It uses
[Amazon DynamoDB Local](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/DynamoDBLocal.DownloadingAndRunning.html)
for real atomic conditional writes, [ElasticMQ](https://github.com/softwaremill/elasticmq/releases)
(the `elasticmq-server-all` jar) for SQS, and moto server for CloudWatch:

```bash
python -m venv .venv && .venv/Scripts/pip install -r requirements-dev.txt "moto[server]==5.0.25"
python scripts/local_stack.py --ddb-local-dir path/to/dynamodb_local \
    --elasticmq-jar path/to/elasticmq-server-all.jar --workers 3
# then, in another shell, with the endpoint variables below set:
python -m loadtest.run --tasks 10000
```

Point the load test at the stack with `AWS_ENDPOINT_URL=http://127.0.0.1:5000`,
`AWS_ENDPOINT_URL_SQS=http://127.0.0.1:9324`, `AWS_ENDPOINT_URL_DYNAMODB=http://127.0.0.1:8100` and
`AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test`. The floor UI is at http://127.0.0.1:8000.

Use `127.0.0.1`, not `localhost`, for these on Windows. There, `localhost` tries IPv6 first,
and since these servers listen on IPv4 only, every request stalls for ~2 s (see Results, bug 4).

On Windows, if DynamoDB Local dies with `Unable to establish loopback connection`, add
`--java-socket-dir C:/Users/Public`. Java puts a socket file in the temp folder, and a long
temp path or one containing spaces is rejected.

### Option C: real AWS (free tier)

```bash
aws configure                                   # your own IAM user, not root
unset AWS_ENDPOINT_URL
LEDGER_BILLING=PROVISIONED python -m dispatcher.infra up   # strictly free tier (see Cost)
uvicorn dispatcher.order_service:app --port 8000
WORKER_ID=robot-1 uvicorn dispatcher.worker:app --port 8001
```

The services run on your machine and talk to real SQS, DynamoDB and CloudWatch, so there's
nothing to host. Open CloudWatch → Dashboards → `WarehouseDispatcher`.

### Option D: Kubernetes (kind) + Terraform, with a chaos test

The same image runs on a local 3-node [kind](https://kind.sigs.k8s.io/) cluster, with LocalStack
inside the cluster and Terraform creating the AWS resources. CI runs exactly these steps
(`.github/workflows/k8s.yml`).

```bash
kind create cluster --name dispatcher --config k8s/kind-config.yaml
kubectl apply -f k8s/namespace.yaml -f k8s/localstack.yaml
kubectl -n dispatcher rollout status deploy/localstack --timeout=300s
kubectl -n dispatcher port-forward svc/localstack 4566:4566 &

pip install terraform-local                      # tflocal = terraform pointed at LocalStack
(cd infra/terraform && tflocal init && tflocal apply -auto-approve)

docker build -t warehouse-dispatcher:dev . && kind load docker-image warehouse-dispatcher:dev --name dispatcher
kubectl apply -f k8s/config-local.yaml -f k8s/app.yaml
kubectl -n dispatcher port-forward svc/order-service 8000:8000 &   # floor UI at http://127.0.0.1:8000

TASKS=2000 ./scripts/chaos_test.sh               # kill a robot mid-run, then reconcile
kind delete cluster --name dispatcher            # teardown
```

**Chaos test.** The load test runs inside the cluster as a Job (`k8s/loadtest-job.yaml`), so it
reaches every robot pod through the headless `worker` Service. Once all orders are submitted,
the script force-deletes one worker pod with no grace period, like a robot losing power. The
messages it held stay invisible for the 30 s visibility timeout, and its ledger claims stay held
for the 30 s lease. After that, another robot takes them over. The run passes only if no task
is lost and none is completed twice.

What it can't see: a killed pod's in-memory `/completed` list dies with it. That worker is
reported under `workers_lost`, and the duplicate check covers only the surviving workers' lists
(the ledger still covers every task). The killed delivery also counts toward `maxReceiveCount`,
so a few tasks can reach the DLQ after only two real failures.

| Design choice | Why |
|---|---|
| Terraform for AWS resources, `infra.py` kept | Terraform is the reviewable, repeatable path for a real account. `infra.py` still powers Compose, no-Docker mode and the load test's reset, so the names and settings live in both. `infra/terraform/main.tf` notes which env var each variable mirrors. |
| No queue URLs in config | Services look queues up by name, so one ConfigMap works for LocalStack and AWS. |
| Two probes on the order service | Readiness uses `/ready` (SQS reachable), so traffic waits for the queue. Liveness uses `/health`, so a slow SQS never causes a restart loop. |
| Headless `worker` Service | DNS returns one address per pod, which is what the floor UI and load test need. It replaces Docker DNS from Compose. |
| `enableServiceLinks: false` | Otherwise Kubernetes injects `WORKER_PORT=tcp://...` into every pod, which `floor.py` reads as a port number. |
| Credentials in a Secret | Fake for LocalStack. On EKS, use Pod Identity or IRSA with the Terraform policy and delete the Secret. |
| IAM policy, not user, in Terraform | An access key created by Terraform would sit in its state file. The policy grants only the runtime calls the services make (no Scan, CreateTable or PurgeQueue). Metrics are restricted to the `WarehouseDispatcher` namespace. |

On real AWS: `cd infra/terraform && terraform init && terraform apply`, then attach the
`warehouse-dispatcher-app` policy to the identity the services run as. `terraform destroy` removes
everything it created. Terraform doesn't create the CloudWatch dashboard yet; `infra up` still does.

## Tests

```bash
pytest -q tests/unit                                    # 25 tests, ~15 s, no Docker
RUN_INTEGRATION=1 AWS_ENDPOINT_URL=http://localhost:4566 \
  AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test pytest -q tests/integration
```

Unit tests cover the ledger state machine (claim, duplicate, lease takeover, stale owner
rejected, failed→reclaim), every worker outcome (success, duplicate, failure, retry,
DLQ redrive, malformed message, stale receipt), the HTTP API (validation, request-ID
propagation into the queue), the floor API (worker discovery, unhealthy workers, DLQ counting)
and the log format.

**A lesson from writing them:** a 20-thread "only one claim wins" test *failed* against
moto, with 2 winners. moto doesn't lock its in-memory table, so its conditional writes
aren't atomic under concurrency, while real DynamoDB's are. The test now runs in the
integration suite against LocalStack or DynamoDB Local. A mock can quietly fail to model the
very property you're testing.

CI (`.github/workflows/ci.yml`): lint + unit tests → start the compose stack →
integration tests → restart workers at 10% failure → 2,000-task smoke load test →
upload results → `docker compose down -v`.

## Load test

```bash
python -m loadtest.run --tasks 10000 --failure-rate 0.1 \
  --worker-urls http://127.0.0.1:8001,http://127.0.0.1:8002,http://127.0.0.1:8003
```

It sends 100 orders × 100 lines, then **re-posts 5% of the orders** to simulate client
retries (~500 genuinely duplicated messages). Then it waits for the queue to drain and
reconciles three independent sources: the ledger, the DLQ, and each worker's own list of
tasks it completed. Duplicates are counted from the workers' lists, so the check doesn't
trust the mechanism it's checking.

**Expected DLQ count:** a task dead-letters only if it fails 3 times in a row:
10,000 × 0.1³ ≈ **10**.

### Results

Measured 2026-12-16 in no-Docker mode on a Windows 11 laptop: ElasticMQ 1.7.1 (SQS),
DynamoDB Local 3.3.2 (ledger), moto (CloudWatch). 3 workers × 4 polling threads,
10% failure rate, 30 s visibility timeout, `maxReceiveCount=3`. Raw output:
[`loadtest/results/sample-10k-local.json`](loadtest/results/sample-10k-local.json).

| Metric | Result |
|---|---|
| Tasks submitted | 10,000 (+500 duplicate messages from 5 re-posted orders) |
| Tasks completed | **9,990** |
| Tasks dead-lettered (expected ≈ 10) | **10** |
| Tasks unaccounted for (must be 0) | **0** |
| Duplicate completions (must be 0) | **0** (from the workers' own lists, which also match the ledger exactly) |
| Duplicate deliveries caught by the ledger | 500 of 500 |
| Pick failures / observed failure rate | 1,142 / 10.3% (configured 10%) |
| Attempts per task (theory ≈ 9,000 / 900 / 90) | 1: 8,969 · 2: 930 · 3: 101 |
| Work spread across 3 workers | 3,317 / 3,370 / 3,303 |
| Submit time / end-to-end time | 6.5 s / 33.3 s |
| Throughput (end to end) | **~300 tasks/s** |

**How to read these numbers:**
- Every 10k run so far has dead-lettered 8 to 11 tasks, consistent with the expected 10.
- **The workers are the bottleneck.** Submitting all 10,500 messages took 6.5 s, then the queue
  drained at ~300 tasks/s. That's 3 workers × 4 threads, each task making about four sequential
  local calls (receive, claim, complete, delete). The live screenshot above was taken during a
  second run, with the backlog at 6,618. These are local-emulator numbers and say nothing about
  real AWS latency.

**Bugs the load test found (both fixed):**
1. *Stale receipts.* An earlier run with moto as the SQS emulator was slow enough that workers
   overran the visibility timeout. SQS handed the message to another worker, and the first
   worker's `DeleteMessage` failed with `ReceiptHandleIsInvalid`, logged as an "unexpected
   error". It's now handled and counted (`StaleReceipts`): the ledger already holds the outcome,
   and the redelivered copy is dropped. (That run was abandoned: moto's SQS rescans the whole
   queue on every receive and managed ~2.5 tasks/s with a 10k backlog. Use ElasticMQ or
   LocalStack for load tests.)
2. *DLQ messages ≠ failed tasks.* The first ElasticMQ run reported "-2 unaccounted tasks". The DLQ
   held 12 messages, but only 10 tasks had failed. The other 2 were the *second copy* of a task
   from a re-posted order: one copy failed 3 times and dead-lettered while the other succeeded.
   The reconciliation now reads task IDs from the DLQ and checks them against the ledger.
   **Design takeaway:** a DLQ redrive tool must check the ledger first. Re-sending such a
   message would be harmless anyway, since the ledger drops it as a duplicate.
3. *Counters spanning runs.* Worker `/stats` counters are lifetime totals, so a second run on the
   same workers double-counted failures. The load test now subtracts a starting snapshot.
4. *`localhost` cost 2 s per request (found while building the UI).* On Windows, `localhost`
   resolves to IPv6 `::1` first, but the local servers listen on IPv4 only, so every call stalled
   ~2 s before falling back. It made the UI's `/api/state` slow and clumpy, and it throttled the
   load test's own order submission (29.2 s then, 6.5 s now). An earlier version of this README
   concluded that "the load generator is the bottleneck". That was this artifact, not the system.
   Local URLs now use `127.0.0.1`.

## Cost and the AWS free tier

| Service | This project's use | Free allowance |
|---|---|---|
| SQS | ~25k requests per 10k-task run | 1M requests/month, always free |
| CloudWatch | 6 custom metrics, 1 dashboard, ~1.5k `PutMetricData`/day per process | 10 metrics, 3 dashboards, 1M API requests |
| DynamoDB | ~3 writes per task | 25 WCU / 25 RCU **provisioned**, always free |

- `LEDGER_BILLING=PROVISIONED` keeps DynamoDB at $0 but throttles at ~25 writes/s, so a 10k
  run takes ~20 minutes. The default `PAY_PER_REQUEST` is fast and costs about **$0.02–0.03
  per 10k-task run**.
- Run the 10k load test on LocalStack. Use real AWS for a short demo and dashboard screenshots.
- AWS accounts created after mid-2025 get a credit-based free plan instead of the 12-month
  tier. The always-free allowances above still apply.
- Set a billing alarm or an AWS Budget (e.g. $1) before you start.

## Teardown

```bash
docker compose down -v                    # LocalStack: removes containers, volumes, all data
python -m dispatcher.infra down           # real AWS: deletes both queues, the table, the dashboard
python -m dispatcher.infra status         # confirm nothing is left
```

CloudWatch custom metrics can't be deleted. They stop costing anything once nothing
publishes to them, and they expire after 15 months.

## Limits and what I'd do next

- **Lease vs pick time.** If a pick takes longer than the lease (30 s), another robot may claim the
  task. The first robot's `complete` is then rejected, so the task is still only *recorded* once,
  but it was *physically* attempted twice. Fix: a heartbeat that extends both the lease and the
  SQS visibility timeout during long picks.
- **"Held" deliveries count toward `maxReceiveCount`.** A task held by a slow robot can reach the
  DLQ without ever failing. Rare at these settings; a heartbeat fixes it too.
- **The DLQ has no consumer.** Terraform now adds a CloudWatch alarm on DLQ depth > 0 (wire
  `alarm_actions` to SNS to get an email). Next step: a redrive tool (SQS `StartMessageMoveTask`).
- **The `/completed` list lives in memory.** It's a test aid that resets on restart. It isn't
  durable state.
- **Local throughput isn't AWS throughput.** LocalStack/moto run on one machine and have
  different latency. Treat load-test numbers as relative, not as a statement about AWS.
- **The floor UI polls.** Every open browser makes `/api/state` call every worker once per second,
  and each worker keeps only its last 500 outcomes. That's fine for a handful of robots and
  viewers. At fleet scale, workers would publish events (SNS/Kinesis) and the UI would subscribe
  over a WebSocket.
- **No auth on the HTTP API, no TLS.** Out of scope for a local demo. In production: API Gateway or
  ALB authentication. Terraform defines a least-privilege IAM policy, but both services share it;
  separate roles per service would tighten it further.
- **One task per order line.** Real systems batch picks by zone and route robots, which is a
  scheduling problem this project deliberately leaves out.
