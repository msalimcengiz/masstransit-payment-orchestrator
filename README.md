# masstransit-payment-orchestrator

[![ci](https://github.com/msalimcengiz/masstransit-payment-orchestrator/actions/workflows/ci.yml/badge.svg)](https://github.com/msalimcengiz/masstransit-payment-orchestrator/actions/workflows/ci.yml)

Payment orchestration on **.NET 10** with **MassTransit**, **RabbitMQ** and **PostgreSQL**, in front of a bank that fails, answers late, and sometimes does the work and loses the answer. A payment is accepted by an API, driven through authorize → capture by a saga in a worker service, and ends in exactly one of three states, with the card charged at most once:

- the API stores the payment and its first message in one transaction (**transactional outbox**), so it keeps accepting payments while RabbitMQ is down
- a **MassTransit saga state machine**, persisted with EF Core, decides each next step; its state and the command it sends commit together
- calls to the bank go through a **Polly** pipeline: timeout per attempt, retry, circuit breaker
- every call carries an idempotency key derived from the payment id, so a repeat (from Polly, from a redelivered message, or from the re-drive job) gets the first answer instead of a second charge
- a **Quartz.NET** job finds payments that stopped moving and pushes them again

The claim "no double charge" is checked from the outside: the bank simulator keeps its own ledger, and the tests, the demo and a chaos run compare it with the orchestrator's database.

## Try it in 3 minutes

**You need:** Docker with Compose v2, and `make`. The .NET SDK runs in a container. All images have native arm64 builds.

```bash
git clone https://github.com/msalimcengiz/masstransit-payment-orchestrator && cd masstransit-payment-orchestrator
make demo    # fresh stack, 8 checked steps (below); the first run builds the images
make test    # 18 unit + 21 integration tests (real PostgreSQL and RabbitMQ via Testcontainers); or `dotnet test` with the .NET 10 SDK
make bench   # end-to-end latency with a healthy, a faulty and a temporarily dead bank (~7 min)
make chaos   # SIGKILL workers, API, RabbitMQ and PostgreSQL under load, then audit against the bank's ledger
make down
```

`make demo` prints each step and fails if something does not behave as described:

| # | Step | What is checked |
|---|---|---|
| 1 | Submit a payment | no merchant key → 401; with one → 202 `Submitted`, a moment later `Completed`; the bank's ledger has one authorization and one capture |
| 2 | Send it again | same `Idempotency-Key` → 200 `Idempotent-Replayed: true`, same id; different amount → 422; 20 copies at once → one payment, one capture |
| 3 | Declines and failed captures | declined card → `Declined`, nothing held; capture refused after authorization → the hold is voided, then `Failed` |
| 4 | Unreliable bank | 20% errors, 15% lost answers, 10% late answers: 100 payments all `Completed`, exactly one capture each |
| 5 | Bank down | 30 payments wait in `Authorizing`; commands land in `authorize-payment_error`; the circuit breaker stops the calls; bank back → the Quartz job re-drives them, all `Completed` |
| 6 | A worker is SIGKILLed with 300 payments in flight | all 300 `Completed`, one capture each |
| 7 | RabbitMQ is SIGKILLed | the API still answers 202; the messages wait in the outbox table; broker back → all `Completed` |
| 8 | Audit | no payment unfinished; captures at the bank = completed payments; none captured twice; no hold left open |

After `make up`: API docs at http://localhost:8098/scalar, RabbitMQ UI at http://localhost:15674 (user `payments`, the demo password from `docker-compose.yml`), sample requests in [requests.http](requests.http).

## How a payment moves

```
client ── POST /payments ─► API ──┐ one transaction: Payments row + OutboxMessage row
                                  ▼
                            PostgreSQL ──(outbox delivery)──► RabbitMQ
                                                                 │
        ┌────────────────────────────────────────────────────────┘
        ▼
  payment-state queue ─► saga (state in PostgreSQL)
        ▲    │ AuthorizePayment / CapturePayment / VoidAuthorization
        │    ▼
        │  bank consumers ── HTTP + Polly ──► bank
        └── PaymentAuthorized / Declined / Captured / CaptureRejected / AuthorizationVoided
```

```
Submitted ─► Authorizing ─► Capturing ─► Completed
                 │              │
                 ▼              ▼ capture rejected
              Declined       Voiding ─► Failed
```

`202 Accepted` means stored, not charged. The client polls `GET /payments/{id}`.

### Where the outbox is, and where it is not

| Place | Outbox? | Why |
|---|---|---|
| API, `POST /payments` | yes (bus outbox) | A payment without its message would never be processed; a message without its payment would charge for nothing. One `SaveChanges` writes both. |
| Saga queue | yes (inbox + outbox) | The new state and the next command commit together, and a redelivered message is recognised by its inbox row. |
| Bank consumers | no | They store nothing. If one dies between the bank's answer and the publish, the command is redelivered, the bank repeats its answer for the same key, and the saga ignores an answer it has already seen. A transaction here would cost several commits per payment and protect nothing; removing it more than doubled throughput (see below). |

### Calling the bank

`Microsoft.Extensions.Http.Resilience` (Polly 8) around a typed `HttpClient`, from the outside in:

| Layer | Setting | Purpose |
|---|---|---|
| Retry | 2 retries, exponential backoff with jitter | transient 5xx, timeouts |
| Circuit breaker | opens at 50% failures over 10 s (min. 20 calls), stays open 5 s | a dead bank is not hammered, and callers fail in microseconds instead of waiting for a timeout each |
| Timeout | 1.5 s per attempt | a hanging call does not hold a worker slot |

Retrying a POST is only safe because of the idempotency key (`auth-<payment id>`, `capture-<payment id>`). A timeout does not mean "not charged": the simulator's slow requests are still processed after the caller has given up.

Around that, MassTransit retries a failed message three times in memory and then moves it to `<queue>_error`. When the failure is an open circuit, the consumer instead waits for the break duration and tries again, up to three times; meanwhile its prefetch slots are taken, so the remaining commands stay in RabbitMQ.

### Payments that stop moving

A Quartz job (every 2 s) looks for payments that have been in `Authorizing`, `Capturing` or `Voiding` for longer than `StuckAfter` (10 s), and for payments the API stored whose saga never started. It decides nothing: it publishes `PaymentStuck`, the saga re-sends the command for its current step, and the bank's idempotent answer says what really happened. Each push doubles the wait before the next one (up to 8×).

## API

| | |
|---|---|
| `POST /payments` | needs `X-Api-Key` and `Idempotency-Key`; 202, or 200 for a replay |
| `GET /payments/{id}`, `GET /payments?limit=` | the merchant's own payments; another merchant's id is a 404 |
| `GET /admin/summary` | admin key; counts by state, unfinished, re-drives |
| `/healthz`, `/readyz`, `/metrics`, `/openapi/v1.json`, `/scalar` | liveness, readiness, Prometheus, OpenAPI |

Errors are RFC 9457 problem documents with a stable `code` (`validation_failed`, `idempotency_key_reused`, `unauthorized`, `not_found`). The API's readiness checks only PostgreSQL, on purpose: it can take payments without RabbitMQ.

The bank simulator (`src/Bank.Simulator`, port 8099) has `POST /authorizations`, `/authorizations/{id}/capture`, `/authorizations/{id}/void`, plus `GET /admin/ledger` and `POST /admin/faults` (`down`, `errorRate`, `lostResponseRate`, `slowRate`, `slowMs`, `latencyMs`). It deduplicates on the idempotency key and on nothing else: a capture sent with a different key is a second charge, and the ledger would show it.

## Benchmark

`make bench`: 50 payments/s for 30 s per scenario (open model), 2 API instances and 2 workers, one RabbitMQ, one PostgreSQL; the bank simulator answers in 20 ms. End-to-end time is `CompletedAt - SubmittedAt` from the database for every payment in the run, because the API answers long before a payment is finished. Run on a MacBook (Apple M4, Docker VM with 4 CPUs); one run per scenario, so read it as the shape of the behaviour, not as precise figures.

| Bank | Payments | API p95 ms | End-to-end p50 ms | p95 ms | p99 ms | max ms | Bank requests | Repeats absorbed | Re-drives | Audit |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| Healthy | 1501 | 4 | 55 | 68 | 81 | 109 | 3002 | 0 | 0 | ok |
| 10% errors | 1501 | 4 | 56 | 177 | 289 | 529 | 3350 | 0 | 0 | ok |
| 10% of answers lost | 1501 | 4 | 56 | 200 | 309 | 480 | 3336 | 334 | 0 | ok |
| 10% answer after 2.5 s (timeout is 1.5 s) | 1500 | 5 | 57 | 1680 | 3259 | 6554 | 3340 | 339 | 0 | ok |
| Down for 10 s in the middle | 1500 | 16 | 1111 | 11798 | 14798 | 16611 | 3768 | 64 | 83 | ok |
| Healthy, at 120/s (more than the pipeline can finish) | 3601 | 71 | 5313 | 9399 | 9519 | 9637 | 7202 | 0 | 0 | ok |

What the numbers say:

- **Errors and lost answers cost little.** The median does not move; p95 grows by one retry. The lost answers are the interesting row: the bank had already authorized or captured, the repeat arrived with the same key, and the "Repeats absorbed" column is how many second charges that prevented.
- **Late answers cost the timeout.** A request that takes 2.5 s is abandoned after 1.5 s and asked for again, so the tail sits at multiples of 1.5 s.
- **An outage costs the outage plus the recovery.** Nothing fails and nothing is charged twice; payments submitted while the bank was down finish after it returns, pushed by the re-drive job.
- **Above capacity the API keeps answering and RabbitMQ holds the backlog.** At 120 payments/s the API accepted all 3,601 payments (p95 71 ms) and the workers finished them at 104 payments/s, so the last ones waited about 10 s. The limit on this machine is PostgreSQL commits: sampling `pg_stat_activity` under load shows `COMMIT` and the outbox and inbox statements at the top.
- "Audit: ok" means every payment of the scenario completed, and the bank's ledger has exactly one capture for each.

## Chaos test

`make chaos` submits payments from 20 clients for 90 s (85% good cards, 10% that the bank declines, 5% whose capture it refuses) against a bank that refuses 10% of the requests, loses 10% of its answers and answers 5% too late. Meanwhile a worker is SIGKILLed every 6 s, an API instance every third time, and RabbitMQ and PostgreSQL once each. Clients retry with the same `Idempotency-Key`. Then the script waits until every payment has finished and compares what the clients were told, the database, and the bank's ledger. Last run:

> 90 s of payments from 20 clients against a bank that refused 989 requests, lost 891 answers and answered 476 too late, while 13 workers, 4 API instances, RabbitMQ (once) and PostgreSQL (once) were SIGKILLed. 2026-12-25, Darwin arm64.

| | |
|---|---:|
| Payments acknowledged to the client (202/200) | 4983 |
| Requests the client gave up on after 90 s of retries | 0 |
| Payments in the database: completed / declined / failed | 4238 / 501 / 244 |
| Captures in the bank's ledger | 4238 |
| Requests the bank received | 14272 |
| of which repeats it recognised by their idempotency key | 3438 |
| Times the re-drive job pushed a stuck payment | 2149 |
| Messages parked in the error queues | 127 |

| Check | Violations |
|---|---:|
| Acknowledged payments missing from the database | 0 |
| Acknowledged payments stored under a different id | 0 |
| Idempotency keys with more than one payment | 0 |
| Payments that never reached a final state | 0 |
| Payments that ended in the wrong state for their card | 0 |
| Payments captured more than once (double charge) | 0 |
| Completed payments without a capture of their amount | 0 |
| Declined or failed payments that were captured anyway | 0 |
| Finished payments with money still on hold | 0 |
| Captures at the bank that belong to no payment | 0 |
| Unexpected 4xx answers | 0 |

**Result: PASS**

## How each failure is handled

| Failure | What happens |
|---|---|
| Client retries after a timeout | unique index on `(MerchantId, IdempotencyKey)`; the API returns the first payment |
| Two copies of one request at once | one commits; the other hits the unique index, stores nothing (neither payment nor message) and returns the winner |
| API dies after storing the payment | the message is in the outbox table; the other instance delivers it |
| RabbitMQ down | the API keeps accepting; outbox rows wait; workers reconnect |
| Worker dies mid-message | the unacknowledged message is redelivered; the saga's inbox row or the bank's idempotency key makes the repeat harmless |
| Bank returns 5xx or times out | Polly retries with the same key |
| Bank did the work but the answer was lost | the retry gets the stored answer; no second charge |
| Bank down | circuit opens; commands wait, then move to `_error`; payments stay in `Authorizing`; the re-drive job sends fresh commands until one gets through |
| PostgreSQL down | the API answers 500 (clients retry with their key); saga messages fail and are re-driven later |
| Capture refused after authorization | the saga voids the hold before marking the payment `Failed`, so no money stays blocked |
| The same answer arrives twice, or late | the saga ignores events that do not fit its current state |

### Bugs the tests and the benchmark caught

- **The outbox was delivering almost nothing, and the re-drive job was hiding it.** The first benchmark showed a healthy-bank median of 11.6 s at 50 payments/s, with a suspiciously narrow spread: 10 s `StuckAfter` plus the job's 2 s interval. Payments were moving only because the job re-published them. MassTransit's outbox defaults to `REPEATABLE READ` on PostgreSQL; two API instances polling the outbox table kept failing with `40001 could not serialize access`, and the delivery service backs off for at least 3 s after each failure. With `READ COMMITTED` (the row lock already gives the mutual exclusion) the same scenario has a median well under 100 ms. The tests had not noticed, because one payment at a time is delivered instantly.
- **The re-drive job fed a backlog.** In the first chaos run the workers were behind, and the job pushed 6,819 payments that were not stuck, only queued. Every push adds a message to the queue it is waiting in. Each push now doubles the quiet period for that payment, and never-started payments are remembered per worker.
- **A transaction around the bank consumers protected nothing.** With the inbox/outbox on every queue, an overloaded run finished 43 payments/s. The bank consumers store nothing and are already safe to repeat, so the middleware was removed from them; the same run finished 106 payments/s. An integration test now asserts that the saga queue, which does need it, still has it.
- **An open circuit emptied the queues into the error queue.** With a bank failing half of its calls the breaker opened, every waiting command failed instantly three times and was parked, and the backoff above then kept them parked: the demo's unreliable-bank step timed out with 63 of 105 payments unfinished. Commands now wait in place while the circuit is open, and the backoff is capped at 8×.

- **A worker answered for the API.** One chaos run ended with 8 clients receiving `404` for `POST /payments`. An API instance and a worker had been killed together, and Docker gave the restarted worker the address the API instance had before; the gateway still held that address for up to 2 s and reached the worker's health server, which listened on the same port and knows no `/payments`. The worker now listens on its own port, so a stale address is a refused connection, which the gateway reports as 502 and the client retries.
- **The benchmark's own audit was wrong twice.** It selected "the payments of this scenario" by time and sometimes lost the first three or four: the Docker VM's clock is stepped backwards every few minutes on this laptop (`Time jumped backwards` in its journal). Payments are now selected by their idempotency-key prefix. It also reset the bank's ledger while requests the orchestrator had given up on were still running inside the bank, which then appeared as holds belonging to nobody; scenarios now wait for those to end. For the same reason the latencies below 100 ms in the benchmark table carry an error of a few milliseconds at best.

### Known limits

- Messages in the `_error` queues are not consumed by anything. The re-drive job makes them unnecessary for correctness, but in production they need an alert and a retention policy.
- The re-drive job cannot tell "queued for a long time" from "stuck"; the backoff bounds the cost, it does not remove it.
- No scheduled redelivery: that needs RabbitMQ's delayed-exchange plugin or a persistent scheduler. Quartz runs with its in-memory store here, which is enough for a stateless periodic job; each worker runs its own copy, and the saga ignores the second push.
- MassTransit 8 is used because it is the last Apache-2.0 line; version 9 requires a commercial licence.
- The bank is a simulator in memory. It is never killed in the chaos run: its ledger is the reference the audit compares against.

## Tests

| | |
|---|---|
| Unit (18) | the saga on MassTransit's in-memory test harness: every transition, repeated and late messages, re-drive and its backoff; the real `HttpClient` + Polly pipeline against a scripted bank: same key on every retry, timeout, giving up, circuit opening |
| Integration (21) | API, worker and bank simulator in one process against PostgreSQL and RabbitMQ in Testcontainers: the three outcomes, idempotent replay, 20 concurrent copies, merchant isolation, validation |
| Unreliable bank (part of integration) | 30% errors + 20% lost answers, late answers, and an outage longer than all retries: every payment completes with exactly one capture |

## Run it

```bash
make up                         # gateway http://localhost:8098, bank :8099, RabbitMQ UI :15674, PostgreSQL :5438
STUCK_AFTER=00:00:04 make up    # re-drive stuck payments sooner
make k8s-validate               # render deploy/k8s with kustomize and validate it
```

Configuration is environment variables (`ConnectionStrings__Payments`, `RabbitMq__Host`, `Bank__BaseUrl`, `Bank__AttemptTimeout`, `Orchestration__StuckAfter`, `Merchants__Keys__<key>=<merchant>`). The passwords and merchant keys in `docker-compose.yml` are throwaway demo values; `deploy/k8s` reads the real ones from a Secret. Migrations run as a one-shot container (`--migrate`): a compose service locally, a Job on Kubernetes.

## Layout

```
src/Payments.Core           contracts, EF Core model and migrations, the saga, bank consumers, Polly-wrapped bank client,
                            Quartz re-drive job, service registration
src/Payments.Api            minimal API: submit and read payments, merchant keys, problem details
src/Payments.Worker         worker service: hosts MassTransit and Quartz; health and metrics endpoints only
src/Bank.Simulator          the bank, with its own ledger and fault injection
tests/                      xUnit: unit tests; integration tests with Testcontainers
bench/ chaos/ demo/         k6 load scripts and the scripts behind make bench / chaos / demo
deploy/                     nginx gateway config, Kubernetes manifests
```

Stack: .NET 10, C# 14, ASP.NET Core minimal APIs, Worker Service, MassTransit 8 (saga state machine, transactional outbox/inbox), RabbitMQ 4 (quorum queues), EF Core 10 with Npgsql, PostgreSQL 16, Polly 8 via Microsoft.Extensions.Http.Resilience, Quartz.NET, OpenTelemetry metrics, xUnit, Testcontainers, k6, Docker, GitHub Actions.

## License

MIT
