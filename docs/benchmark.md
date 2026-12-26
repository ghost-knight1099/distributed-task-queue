# Local queue benchmark

The client ran on the same Windows host as the producer and one worker. The host had an Intel Core i7-13700HX, 24 logical processors and 31.7 GiB usable memory. Docker Desktop reported 24 CPUs and 15.5 GiB. The stack used Corretto 21.0.13, Spring Boot 3.5.16, PostgreSQL 17.9 and one Kafka 3.9.1 KRaft broker with six partitions per topic. The producer checked the outbox every 100 ms with batches of up to 50.

| Word counts | Correct on first attempt | Wall time | Successful tasks/s | p50 ms | p95 ms | Failure rate |
|---:|---:|---:|---:|---:|---:|---:|
| 100 | 100 | 3.003 s | 33.30 | 350.537 | 1216.935 | 0% |
| 1,000 | 1,000 | 16.568 s | 60.36 | 215.473 | 355.474 | 0% |

## Method

Run `python scripts/benchmark.py --clients 16 --counts 100 1000` from the root after starting the stack. This adds persistent tasks and writes timestamped samples under docs/results. Each of 16 clients submits one three-word payload and polls until completion before starting another. The clock starts before POST and stops after observing the terminal result. The 150 ms sleep between polls contributes to latency. Percentiles use nearest rank on successful samples. A timeout, incorrect result, multiple attempts, failed task or request error counts as failure. Throughput divides verified successes by total wall time.

These are consecutive single runs against already running services without a dedicated warm-up or reset. The smaller run had a slower tail. Run order and background activity can affect results. This exercise measures the complete local client experience for lightweight work. It does not establish maximum Kafka capacity, sustained production throughput or performance for CPU-heavy jobs.


## Verification record

The Maven 3.9.11 sequential reactor completed `mvn verify` in 1 minute 45 seconds. Two unit tests and six JUnit integration tests passed with zero failures, errors or skips. The integration suite took 94.28 seconds. A separate PostgreSQL count found 1,100 benchmark successes with one attempt each, matching 1,100 distinct IDs in the raw client samples.

| Integration case | Observed outcome |
|---|---|
| Testcontainers startup | Fresh PostgreSQL and Kafka containers ran |
| HTTP and concurrency | Eight concurrent submissions with one key returned one ID. The word count and SHA-256 matched. Invalid input, pagination, missing ID and conflicting key checks passed |
| Retry and DLT | Transient recovery on attempt 3. Permanent and exhausted events read from Kafka with attempts 1 and 4. Exhaustion took at least 7 seconds |
| Worker killed before result commit | PROCESSING with zero committed attempts survived. Replacement completed with one committed attempt |
| Publisher killed after Kafka acknowledgement | Unpublished outbox row survived. Replacement published the same event ID again. Task stayed successful at one attempt after the group caught up |
| Two workers | 48 distinct sleep tasks completed once, split 29 and 19 across workers. Main topic group offsets reached the end of all six partitions |

These tests killed disposable application processes. They did not simulate loss of the broker disk, database failover or a whole-machine power failure.
