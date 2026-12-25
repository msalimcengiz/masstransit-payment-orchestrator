# Benchmark

50 payments/s for 30 s per scenario (open model), 2 API instances and 2 workers, one RabbitMQ, one PostgreSQL; the bank simulator answers in 20 ms. 2026-12-25, Darwin arm64.

| Bank | Payments | API p95 ms | End-to-end p50 ms | p95 ms | p99 ms | max ms | Bank requests | Repeats absorbed | Re-drives | Audit |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| Healthy | 1501 | 4 | 55 | 68 | 81 | 109 | 3002 | 0 | 0 | ok |
| 10% errors | 1501 | 4 | 56 | 177 | 289 | 529 | 3350 | 0 | 0 | ok |
| 10% of answers lost | 1501 | 4 | 56 | 200 | 309 | 480 | 3336 | 334 | 0 | ok |
| 10% answer after 2.5 s (timeout is 1.5 s) | 1500 | 5 | 57 | 1680 | 3259 | 6554 | 3340 | 339 | 0 | ok |
| Down for 10 s in the middle | 1500 | 16 | 1111 | 11798 | 14798 | 16611 | 3768 | 64 | 83 | ok |

| Healthy, at 120/s (more than the pipeline can finish) | 3601 | 71 | 5313 | 9399 | 9519 | 9637 | 7202 | 0 | 0 | ok |

Above capacity: 3601 payments were accepted in the load window and finished at 104 payments/s (first submission to last completion). The API keeps answering; the backlog waits in RabbitMQ.
