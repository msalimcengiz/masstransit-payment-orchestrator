#!/usr/bin/env bash
# What the orchestrator does to a payment's end-to-end time (submitted → final state) when the bank
# misbehaves, and how many payments a second the pipeline can finish.
#
# The bank simulator answers in BANK_LATENCY_MS; each scenario changes how it misbehaves. End-to-end
# times come from the database (CompletedAt - SubmittedAt of every payment in the run), not from the
# load generator, because the API answers 202 long before a payment is finished. After every
# scenario the bank's ledger is compared with the database.
set -euo pipefail
cd "$(dirname "$0")/.."

RATE=${RATE:-50}
OVERLOAD_RATE=${OVERLOAD_RATE:-120}
DURATION=${DURATION:-30}
BANK_LATENCY_MS=${BANK_LATENCY_MS:-20}
RESULTS="$PWD/bench/results"
mkdir -p "$RESULTS"
rm -f "$RESULTS"/*.json

sql() { docker compose exec -T postgres psql -U payments -d payments -At -F ' ' -c "$1"; }
bank() { curl -s -X POST localhost:8099/admin/faults -H 'Content-Type: application/json' -d "$1" >/dev/null; }
k6() {  # name [-e VAR=value ...]
  local name=$1
  shift
  docker run --rm --network payments_default -v "$PWD/bench:/scripts:ro" -v "$RESULTS:/results" \
    -e NAME="$name" -e DURATION="${DURATION}s" "$@" grafana/k6:1.2.3 run --quiet /scripts/load.js >/dev/null
}
drain() {  # waits until no payment is unfinished
  for _ in $(seq 1 300); do
    curl -s -m 5 localhost:8098/admin/summary -H 'X-Api-Key: demo-key-admin' \
      | python3 -c 'import json,sys; s=json.load(sys.stdin); sys.exit(0 if s["unfinished"] + s["notStarted"] == 0 else 1)' 2>/dev/null && return 0
    sleep 1
  done
  echo "payments still unfinished after 5 minutes" >&2
  return 1
}
# One table row from the database and the bank's ledger for the payments of scenario $name.
# They are found by their Idempotency-Key prefix, not by time: the clock of a Docker VM on a laptop
# gets stepped backwards now and then, and a time window then loses the first payments of a run.
row() {  # label name
  local stats captures doubles
  stats=$(sql "select count(*), count(*) filter (where \"CurrentState\" = 'Completed'),
      round((percentile_cont(0.5) within group (order by ms))::numeric), round((percentile_cont(0.95) within group (order by ms))::numeric),
      round((percentile_cont(0.99) within group (order by ms))::numeric), round(max(ms)::numeric), sum(\"Redrives\"),
      round((count(*) / extract(epoch from max(\"CompletedAt\") - min(\"SubmittedAt2\")))::numeric)
    from (select s.*, extract(epoch from s.\"CompletedAt\" - p.\"CreatedAt\") * 1000 as ms, p.\"CreatedAt\" as \"SubmittedAt2\"
      from \"Payments\" p left join \"PaymentStates\" s on s.\"CorrelationId\" = p.\"Id\" where p.\"IdempotencyKey\" like '$2-%') t")
  curl -s localhost:8099/admin/ledger > "$RESULTS/$2-bank.json"
  sql "select replace(p.\"Id\"::text, '-', '') from \"Payments\" p join \"PaymentStates\" s on s.\"CorrelationId\" = p.\"Id\" where p.\"IdempotencyKey\" like '$2-%' and s.\"CurrentState\" = 'Completed'" > "$RESULTS/$2-completed.txt"
  python3 - "$1" "$RESULTS/$2.json" "$RESULTS/$2-bank.json" "$RESULTS/$2-completed.txt" $stats <<'PY'
import collections, json, sys
label, k6_file, bank_file, completed_file, total, completed, p50, p95, p99, worst, redrives, drained_per_s = sys.argv[1:]
k6 = json.load(open(k6_file))["metrics"]
bank = json.load(open(bank_file))
per_payment = collections.Counter(c["reference"] for c in bank["captures"])
completed_ids = set(open(completed_file).read().split())
# Every payment of the run completed, and the bank captured exactly those payments, once each.
problems = []
if total != completed: problems.append(f"{int(total) - int(completed)} not completed")
if int(total) != k6["iterations"]["values"]["count"]: problems.append(f'{k6["iterations"]["values"]["count"]} submitted, {total} in the database')
if set(per_payment) != completed_ids:
    problems.append(f"{len(set(per_payment) - completed_ids)} captures without a completed payment, {len(completed_ids - set(per_payment))} completed without a capture")
    print("captured but not completed in this run:", sorted(set(per_payment) - completed_ids)[:10], file=sys.stderr)
if max(per_payment.values(), default=0) > 1: problems.append("captured twice")
audit = "ok" if not problems else "BROKEN: " + "; ".join(problems)
print(f'| {label} | {total} | {k6["http_req_duration"]["values"]["p(95)"]:.0f} | {p50} | {p95} | {p99} | {worst} | '
      f'{bank["requests"]} | {bank["duplicateRequests"]} | {redrives} | {audit} |', end="")
if "more than" in label:
    print(f"\n\nAbove capacity: {total} payments were accepted in the load window and finished at {drained_per_s} payments/s "
          f"(first submission to last completion). The API keeps answering; the backlog waits in RabbitMQ.", end="")
PY
  echo
}
scenario() {  # label name faults-json [k6 args...]; set BEFORE_LOAD to run something in the background during the load
  local label=$1 name=$2 faults=$3
  shift 3
  echo "  $label" >&2
  curl -s -X POST localhost:8099/admin/reset >/dev/null
  bank "$faults"
  if [ -n "${DURING_LOAD:-}" ]; then ( eval "$DURING_LOAD" ) & fi
  k6 "$name" "$@"
  wait
  bank "{\"latencyMs\":$BANK_LATENCY_MS}"
  drain
  row "$label" "$name"
  # Requests the orchestrator gave up on are still running inside the bank (that is the point of the
  # slow scenario). Let them end before the next scenario resets the ledger, or they land in it.
  sleep 4
}

docker compose down -v --remove-orphans >/dev/null 2>&1 || true
docker compose up -d --build --wait >/dev/null 2>&1
echo "stack up; warming up" >&2
bank "{\"latencyMs\":$BANK_LATENCY_MS}"
DURATION=20 k6 warmup -e RATE="$RATE"
drain

L="\"latencyMs\":$BANK_LATENCY_MS"
{
  echo "# Benchmark"
  echo
  echo "$RATE payments/s for $DURATION s per scenario (open model), 2 API instances and 2 workers, one RabbitMQ, one PostgreSQL; the bank simulator answers in $BANK_LATENCY_MS ms. $(date -u +%Y-%m-%d), $(uname -sm)."
  echo
  echo "| Bank | Payments | API p95 ms | End-to-end p50 ms | p95 ms | p99 ms | max ms | Bank requests | Repeats absorbed | Re-drives | Audit |"
  echo "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|"
  scenario "Healthy" healthy "{$L}" -e RATE="$RATE"
  scenario "10% errors" errors "{$L,\"errorRate\":0.1}" -e RATE="$RATE"
  scenario "10% of answers lost" lost "{$L,\"lostResponseRate\":0.1}" -e RATE="$RATE"
  scenario "10% answer after 2.5 s (timeout is 1.5 s)" slow "{$L,\"slowRate\":0.1,\"slowMs\":2500}" -e RATE="$RATE"
  DURING_LOAD="sleep 10; bank '{$L,\"down\":true}'; sleep 10; bank '{$L}'" \
    scenario "Down for 10 s in the middle" outage "{$L}" -e RATE="$RATE"
  echo
  scenario "Healthy, at $OVERLOAD_RATE/s (more than the pipeline can finish)" overload "{$L}" -e RATE="$OVERLOAD_RATE"
} > "$RESULTS/summary.md"

cat "$RESULTS/summary.md"
grep -q BROKEN "$RESULTS/summary.md" && { echo "the audit failed" >&2; exit 1; }
exit 0
