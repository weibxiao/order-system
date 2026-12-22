#!/usr/bin/env bash
# Usage: scripts/build-images.sh [registry-prefix] [tag]
#   scripts/build-images.sh                       -> ordering/<svc>:1.0.0 (local)
#   scripts/build-images.sh ghcr.io/acme 1.0.0    -> ghcr.io/acme/<svc>:1.0.0
set -euo pipefail
cd "$(dirname "$0")/.."
PREFIX="${1:-ordering}"
TAG="${2:-1.0.0}"
for svc in order-service inventory-service payment-service shipping-service notification-service; do
  docker build --build-arg MODULE="$svc" -t "$PREFIX/$svc:$TAG" .
done
