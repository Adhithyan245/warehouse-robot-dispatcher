"""Run the whole system as local processes, without Docker.

    python scripts/local_stack.py --ddb-local-dir path/to/dynamodb_local \
        --elasticmq-jar path/to/elasticmq-server.jar --workers 3

Starts:
  * Amazon DynamoDB Local (Java)  on :8100  - real atomic conditional writes
  * ElasticMQ (Java, SQS API)     on :9324  - if --elasticmq-jar is given
  * moto server                   on :5000  - CloudWatch (and SQS without ElasticMQ)
  * order service                 on :8000
  * N robot workers               on :8001..
Ctrl+C stops everything. Logs go to ./.local-logs/.

Use this when Docker is unavailable; docker compose + LocalStack is the main path.
"""
from __future__ import annotations

import argparse
import os
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PY = sys.executable


def wait_http(url: str, timeout: float = 60) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            urllib.request.urlopen(url, timeout=2)
            return
        except Exception as e:  # noqa: BLE001
            if getattr(e, "code", None):  # any HTTP response means it is up
                return
            time.sleep(0.5)
    raise RuntimeError(f"{url} did not come up")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--ddb-local-dir", required=True, help="folder containing DynamoDBLocal.jar")
    ap.add_argument("--workers", type=int, default=3)
    ap.add_argument("--failure-rate", default="0.1")
    ap.add_argument("--java-socket-dir", default=None,
                    help="short path without spaces for Java's internal socket files; needed on Windows "
                         "when the temp path is long or has spaces (e.g. C:/Users/Public)")
    ap.add_argument("--elasticmq-jar", default=None,
                    help="ElasticMQ server jar for SQS. Strongly recommended for load tests: moto's SQS "
                         "rescans the whole queue on every receive and slows to a few tasks/s at 10k messages")
    args = ap.parse_args()

    logs = ROOT / ".local-logs"
    logs.mkdir(exist_ok=True)
    # 127.0.0.1, never "localhost": on Windows "localhost" tries IPv6 (::1) first, and since these
    # servers listen on IPv4 only, every request would stall ~2 s before falling back.
    env = {
        **os.environ,
        "AWS_ACCESS_KEY_ID": "test", "AWS_SECRET_ACCESS_KEY": "test", "AWS_REGION": "us-east-1",
        "AWS_ENDPOINT_URL": "http://127.0.0.1:5000",
        "AWS_ENDPOINT_URL_DYNAMODB": "http://127.0.0.1:8100",
        **({"AWS_ENDPOINT_URL_SQS": "http://127.0.0.1:9324"} if args.elasticmq_jar else {}),
        "METRICS_FLUSH_S": os.environ.get("METRICS_FLUSH_S", "10"),
        "PYTHONPATH": str(ROOT),
    }
    procs: list[subprocess.Popen] = []

    def spawn(name: str, cmd: list[str], extra_env: dict | None = None, cwd: Path = ROOT):
        f = open(logs / f"{name}.log", "w")
        p = subprocess.Popen(cmd, cwd=cwd, env={**env, **(extra_env or {})}, stdout=f, stderr=subprocess.STDOUT)
        procs.append(p)
        return p

    try:
        ddb = Path(args.ddb_local_dir)
        java_opts = [f"-Djdk.net.unixdomain.tmpdir={args.java_socket_dir}"] if args.java_socket_dir else []
        spawn("dynamodb-local", ["java", *java_opts, f"-Djava.library.path={ddb / 'DynamoDBLocal_lib'}", "-jar",
                                 str(ddb / "DynamoDBLocal.jar"), "-inMemory", "-sharedDb", "-port", "8100"], cwd=ddb)
        spawn("moto", [PY, "-m", "moto.server", "-p", "5000"])
        if args.elasticmq_jar:
            spawn("elasticmq", ["java", *java_opts, "-jar", str(Path(args.elasticmq_jar))])
            wait_http("http://127.0.0.1:9324/?Action=ListQueues")
        wait_http("http://127.0.0.1:8100")
        wait_http("http://127.0.0.1:5000/moto-api/")
        subprocess.run([PY, "-m", "dispatcher.infra", "up"], cwd=ROOT, env=env, check=True)

        uv = [PY, "-m", "uvicorn", "--host", "127.0.0.1", "--no-access-log"]
        worker_urls = ",".join(f"http://127.0.0.1:{8000 + i}" for i in range(1, args.workers + 1))
        spawn("order-service", uv + ["dispatcher.order_service:app", "--port", "8000"], {"WORKER_URLS": worker_urls})
        for i in range(1, args.workers + 1):
            spawn(f"worker-{i}", uv + ["dispatcher.worker:app", "--port", str(8000 + i)],
                  {"WORKER_ID": f"robot-{i}", "FAILURE_RATE": args.failure_rate})
        wait_http("http://127.0.0.1:8000/health")
        for i in range(1, args.workers + 1):
            wait_http(f"http://127.0.0.1:{8000 + i}/health")
        urls = ",".join(f"http://127.0.0.1:{8000 + i}" for i in range(1, args.workers + 1))
        print(f"stack up. order service http://127.0.0.1:8000  workers {urls}", flush=True)
        print(f"logs in {logs}. Ctrl+C to stop.", flush=True)
        while all(p.poll() is None for p in procs):
            time.sleep(1)
        print("a process exited unexpectedly; check the logs", file=sys.stderr)
    except KeyboardInterrupt:
        pass
    finally:
        for p in reversed(procs):
            p.terminate()
        for p in procs:
            try:
                p.wait(timeout=30)
            except subprocess.TimeoutExpired:
                p.kill()
        print("stopped")


if __name__ == "__main__":
    main()
