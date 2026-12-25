#!/usr/bin/env bash
# Guided demo: builds and starts the API (2×), the workers (2×), the bank simulator, RabbitMQ and
# PostgreSQL, walks through the main behaviours and checks each one. Needs only Docker.
# The first run builds the images (a few minutes); later runs take about two minutes.
set -euo pipefail
cd "$(dirname "$0")/.."

STATE="$PWD/.demo-state"   # inside the project: Docker Desktop/Colima only share the home directory
rm -rf "$STATE" && mkdir -p "$STATE"
py() {  # phase first-step-number
  docker run --rm --network payments_default -v "$PWD/demo:/demo:ro" -v "$STATE:/tmp" -w /demo \
    -e DEMO_STEP="$2" python:3.13-alpine python -u demo.py "$1"
}
quiet() { "$@" >/dev/null 2>&1; }
export STUCK_AFTER=00:00:04   # re-drive stuck payments after 4 s instead of 10, so the outage step is quick

echo "Building and starting 2× API, 2× worker, the bank simulator, RabbitMQ and PostgreSQL (fresh data)…"
quiet docker compose down -v
quiet docker compose up -d --build --wait
py basics 1

victim=$(docker compose ps -q worker | head -1)
quiet docker kill -s KILL "$victim"
py after_worker_kill 7
quiet docker start "$victim"

quiet docker compose kill -s KILL rabbitmq
py broker_down 7
quiet docker compose start rabbitmq
py after_broker_restart 8
rm -rf "$STATE"
echo "Explore: API docs http://localhost:8098/scalar · RabbitMQ http://localhost:15674 · requests.http · stop → make down"
