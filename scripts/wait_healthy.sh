#!/usr/bin/env bash
# Wait until the order service and every worker answer /health.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
for _ in $(seq 1 60); do
  if curl -sf http://localhost:8000/health >/dev/null; then
    urls=$(bash "$here/worker_urls.sh" 2>/dev/null || true)
    ok=1
    IFS=, read -ra list <<<"$urls"
    [ ${#list[@]} -gt 0 ] || ok=0
    for u in "${list[@]}"; do curl -sf "$u/health" >/dev/null || ok=0; done
    if [ "$ok" = 1 ]; then echo "healthy: order-service + ${#list[@]} workers"; exit 0; fi
  fi
  sleep 2
done
echo "stack did not become healthy" >&2
docker compose ps
docker compose logs --tail 50
exit 1
