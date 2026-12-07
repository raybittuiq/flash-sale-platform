#!/usr/bin/env bash
# Pre-warm CDN edge caches for a drop (runbook: T-30 minutes).
#
# Usage:
#   BASE_URL=https://shop.example.com scripts/cache_warmer.sh <drop_id>
#
# Optional:
#   PATHS_FILE   file with one extra URL path per line (e.g. item detail pages)
#   ROUNDS       how many times to request each path (default 3, to reach several edge nodes)
#   MAX_PARALLEL concurrent requests (default 10)
set -euo pipefail

DROP_ID="${1:?usage: cache_warmer.sh <drop_id>}"
BASE_URL="${BASE_URL:?set BASE_URL, e.g. https://shop.example.com}"
ROUNDS="${ROUNDS:-3}"
MAX_PARALLEL="${MAX_PARALLEL:-10}"

paths=("/events/${DROP_ID}" "/items?drop_id=${DROP_ID}")
if [[ -n "${PATHS_FILE:-}" ]]; then
  while IFS= read -r line; do
    [[ -n "$line" ]] && paths+=("$line")
  done < "$PATHS_FILE"
fi

warm() {
  local code
  if code=$(curl -s -o /dev/null -w '%{http_code} %{time_total}s' --max-time 10 "${BASE_URL}$1"); then
    echo "$1 -> ${code}"
  else
    echo "$1 -> request failed"
  fi
}

for ((round = 1; round <= ROUNDS; round++)); do
  for path in "${paths[@]}"; do
    warm "$path" &
    while (( $(jobs -rp | wc -l) >= MAX_PARALLEL )); do sleep 0.1; done
  done
done
wait
echo "Warmed ${#paths[@]} paths x ${ROUNDS} rounds against ${BASE_URL}"
