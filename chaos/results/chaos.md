# Chaos test

90 s of payments from 20 clients against a bank that refused 989 requests, lost 891 answers and answered 476 too late, while 13 workers, 4 API instances, RabbitMQ (once) and PostgreSQL (once) were SIGKILLed. 2026-12-25, Darwin arm64.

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
