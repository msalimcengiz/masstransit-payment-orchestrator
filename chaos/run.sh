#!/usr/bin/env bash
# Chaos test for the payment orchestrator.
#
# Submits payments for DURATION seconds against a bank that refuses 10% of the requests, loses 10%
# of its answers and answers 5% too late, while this script SIGKILLs a worker every few seconds,
# an API instance every third time, and RabbitMQ and PostgreSQL once each. Clients retry with the
# same Idempotency-Key. Then it waits until every payment has finished and compares three records
# of what happened: what the clients were told, the orchestrator's database, and the bank's ledger.
set -euo pipefail
cd "$(dirname "$0")/.."

DURATION=${DURATION:-90}
RESULTS="$PWD/chaos/results"
mkdir -p "$RESULTS"
export STUCK_AFTER=00:00:05

sql() { docker compose exec -T postgres psql -U payments -d payments -At -F ' ' -c "$1"; }
bank() { curl -s -X POST localhost:8099/admin/faults -H 'Content-Type: application/json' -d "$1" >/dev/null; }
summary() { curl -s -m 5 localhost:8098/admin/summary -H 'X-Api-Key: demo-key-admin'; }

docker compose down -v --remove-orphans >/dev/null 2>&1 || true
docker compose up -d --build --wait >/dev/null 2>&1
bank '{"errorRate":0.1,"lostResponseRate":0.1,"slowRate":0.05,"slowMs":2500,"latencyMs":20}'
echo "stack up, bank unreliable; load for ${DURATION}s"

: > "$RESULTS/log.txt"
docker run --rm --network payments_default -v "$PWD/chaos:/scripts:ro" \
  -e DURATION="${DURATION}s" grafana/k6:1.2.3 run --quiet /scripts/load.js \
  2> >(grep -oE '(ACK|GAVEUP|UNEXPECTED) [0-9a-f-]+( [0-9a-f-]+ [a-z_]+| [0-9]+)?' > "$RESULTS/log.txt") &
K6=$!

worker_kills=0 api_kills=0 broker_killed=no db_killed=no
start=$SECONDS
end=$((SECONDS + DURATION - 10))
kill_one() {  # service
  local ids victim
  ids=($(docker compose ps -q "$1"))
  [ ${#ids[@]} -gt 0 ] || return 1
  victim=${ids[$((RANDOM % ${#ids[@]}))]}
  docker kill -s KILL "$victim" >/dev/null 2>&1 || return 1
  ( sleep 2; docker start "$victim" >/dev/null 2>&1 || true ) &
}
while [ $SECONDS -lt $end ]; do
  sleep 6
  kill_one worker && worker_kills=$((worker_kills + 1))
  if [ $((worker_kills % 3)) -eq 0 ]; then kill_one api && api_kills=$((api_kills + 1)); fi
  elapsed=$((SECONDS - start))
  if [ "$broker_killed" = no ] && [ $elapsed -gt $((DURATION / 3)) ]; then
    echo "killing RabbitMQ"
    docker compose kill -s KILL rabbitmq >/dev/null 2>&1
    ( sleep 4; docker compose start rabbitmq >/dev/null 2>&1 ) &
    broker_killed=yes
  elif [ "$db_killed" = no ] && [ $elapsed -gt $((DURATION * 2 / 3)) ]; then
    echo "killing PostgreSQL"
    docker compose kill -s KILL postgres >/dev/null 2>&1
    ( sleep 4; docker compose start postgres >/dev/null 2>&1 ) &
    db_killed=yes
  fi
done
wait $K6 || true
wait
echo "load finished; SIGKILLed $worker_kills workers, $api_kills API instances, RabbitMQ and PostgreSQL once each"

docker compose up -d --wait >/dev/null 2>&1
bank '{}'
echo "everything is back and the bank is healthy; waiting for unfinished payments"
drained=no
for _ in $(seq 1 120); do
  if summary | python3 -c 'import json,sys; s=json.load(sys.stdin); sys.exit(0 if s["unfinished"] + s["notStarted"] == 0 else 1)' 2>/dev/null; then
    drained=yes
    break
  fi
  sleep 2
done

sql 'select p."IdempotencyKey", replace(p."Id"::text, $$-$$, $$$$), p."Amount", p."CardToken", coalesce(s."CurrentState", $$NotStarted$$), coalesce(s."Redrives", 0)
     from "Payments" p left join "PaymentStates" s on s."CorrelationId" = p."Id"' > "$RESULTS/payments.txt"
curl -s localhost:8099/admin/ledger > "$RESULTS/bank.json"
errors=0
for q in authorize-payment_error capture-payment_error void-authorization_error payment-state_error; do
  n=$(docker compose exec -T rabbitmq rabbitmqctl -q list_queues name messages 2>/dev/null | awk -v q="$q" '$1 == q { print $2 }')
  errors=$((errors + ${n:-0}))
done

python3 - "$RESULTS" "$DURATION" "$worker_kills" "$api_kills" "$drained" "$errors" <<'PY'
import collections, datetime, json, platform, sys
results, duration, worker_kills, api_kills, drained, error_queue = sys.argv[1:]
log = collections.defaultdict(list)
for line in open(f"{results}/log.txt"):
    kind, *rest = line.split()
    log[kind].append(rest)
payments = {}            # payment id → (key, amount, card, state, redrives)
by_key = collections.Counter()
for line in open(f"{results}/payments.txt"):
    key, pid, amount, card, state, redrives = line.split()
    payments[pid] = (key, float(amount), card, state, int(redrives))
    by_key[key] += 1
bank = json.load(open(f"{results}/bank.json"))
captures = collections.defaultdict(list)
for c in bank["captures"]:
    captures[c["reference"]].append(float(c["amount"]))
holds = collections.Counter(a["reference"] for a in bank["authorizations"] if a["status"] == "authorized")
id_of = {key: pid for pid, (key, *_) in payments.items()}
expected = {"tok_visa": "Completed", "tok_declined": "Declined", "tok_capture_fails": "Failed"}
states = collections.Counter(p[3] for p in payments.values())
acked = {key: pid.replace("-", "") for key, pid, _ in log["ACK"]}

checks = [
    ("Acknowledged payments missing from the database", sum(1 for k in acked if k not in id_of)),
    ("Acknowledged payments stored under a different id", sum(1 for k, i in acked.items() if k in id_of and id_of[k] != i)),
    ("Idempotency keys with more than one payment", sum(1 for c in by_key.values() if c > 1)),
    ("Payments that never reached a final state", sum(1 for p in payments.values() if p[3] not in expected.values())),
    ("Payments that ended in the wrong state for their card", sum(1 for p in payments.values() if p[3] in expected.values() and p[3] != expected[p[2]])),
    ("Payments captured more than once (double charge)", sum(1 for pid in payments if len(captures[pid]) > 1)),
    ("Completed payments without a capture of their amount", sum(1 for pid, p in payments.items() if p[3] == "Completed" and captures[pid] != [p[1]])),
    ("Declined or failed payments that were captured anyway", sum(1 for pid, p in payments.items() if p[3] in ("Declined", "Failed") and captures[pid])),
    ("Finished payments with money still on hold", sum(1 for pid, p in payments.items() if p[3] in ("Declined", "Failed") and holds[pid])),
    ("Captures at the bank that belong to no payment", sum(1 for ref in captures if ref not in payments)),
    ("Unexpected 4xx answers", len(log["UNEXPECTED"])),
]
ok = all(v == 0 for _, v in checks) and len(acked) > 0 and drained == "yes"
lines = [
    "# Chaos test", "",
    f"{duration} s of payments from 20 clients against a bank that refused {bank['refused']} requests, lost {bank['lostResponses']} answers "
    f"and answered {bank['slow']} too late, while {worker_kills} workers, {api_kills} API instances, RabbitMQ (once) and PostgreSQL (once) "
    f"were SIGKILLed. {datetime.datetime.now(datetime.timezone.utc):%Y-%m-%d}, {platform.system()} {platform.machine()}.", "",
    "| | |", "|---|---:|",
    f"| Payments acknowledged to the client (202/200) | {len(acked)} |",
    f"| Requests the client gave up on after 90 s of retries | {len(log['GAVEUP'])} |",
    f"| Payments in the database: completed / declined / failed | {states['Completed']} / {states['Declined']} / {states['Failed']} |",
    f"| Captures in the bank's ledger | {len(bank['captures'])} |",
    f"| Requests the bank received | {bank['requests']} |",
    f"| of which repeats it recognised by their idempotency key | {bank['duplicateRequests']} |",
    f"| Times the re-drive job pushed a stuck payment | {sum(p[4] for p in payments.values())} |",
    f"| Messages parked in the error queues | {error_queue} |", "",
    "| Check | Violations |", "|---|---:|",
    *[f"| {name} | {value} |" for name, value in checks], "",
    f"**Result: {'PASS' if ok else 'FAIL'}**" + ("" if drained == "yes" else " (payments were still unfinished after 4 minutes)"), "",
]
open(f"{results}/chaos.md", "w").write("\n".join(lines))
print("\n".join(lines))
sys.exit(0 if ok else 1)
PY
