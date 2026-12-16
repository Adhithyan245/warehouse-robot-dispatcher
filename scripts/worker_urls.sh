#!/usr/bin/env bash
# Print comma-separated host URLs for every running worker replica.
set -euo pipefail
n=$(docker compose ps -q worker | wc -l)
urls=()
for i in $(seq 1 "$n"); do
  port=$(docker compose port --index "$i" worker 8000 | cut -d: -f2)
  urls+=("http://localhost:$port")
done
(IFS=,; echo "${urls[*]}")
