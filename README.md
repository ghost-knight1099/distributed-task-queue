# Distributed Task Queue

A local asynchronous task service using Java 21, Spring Boot 3.5.16, PostgreSQL and Kafka in KRaft mode. The API accepts work while a separate JVM executes it.

```mermaid
flowchart LR
  Client -->|POST / GET| API
  API -->|one transaction| DB[(Tasks and outbox)]
  DB --> Publisher
  Publisher -->|task ID key| Kafka
  Kafka -->|tasks and tasks.retry| Worker
  Worker -->|results or delayed outbox rows| DB
  Worker -->|confirmed failure event| DLT[tasks.dlt]
```

## Run locally

Use Docker Compose, Java 21 and Maven 3.9. From the repository root in PowerShell run

```powershell
if (!(Test-Path .env)) { "DB_PASSWORD=$([guid]::NewGuid().ToString('N'))" | Set-Content -Encoding ascii .env }
docker compose up -d --wait
mvn clean package
.\scripts\start.ps1 -Demo
```

The script prints process IDs and writes logs under .tools. Allow both JVMs time to start. On other platforms launch the producer and worker jars separately with the corresponding port and demo profile.

```sh
java -jar producer-service/target/producer-service-1.0.jar --server.port=18080 --spring.profiles.active=demo
java -jar worker-service/target/worker-service-1.0.jar --server.port=18081 --spring.profiles.active=demo
```

Check /actuator/health and /actuator/metrics on ports 18080 and 18081. For a second group member run `./scripts/start.ps1 -Demo -SecondWorker` on Windows. Stop the printed JVM processes before running `docker compose down`. Named volumes retain data. Compose and Spring read DB_PASSWORD from .env in the project root. On other platforms create this file with a random password before starting Compose.

## Submit and inspect

Bash or PowerShell 7.3+ with native curl

```sh
curl -i -H 'Content-Type: application/json' -H 'Idempotency-Key: example-1' -d '{"type":"WORD_COUNT","payload":{"text":"hello from Kafka"}}' http://127.0.0.1:18080/api/v1/tasks
curl 'http://127.0.0.1:18080/api/v1/tasks?status=SUCCESS&page=0&size=20'
```

HTTP 202 includes an id and relative statusUrl. GET that path on port 18080 to read attempts, result and error. Reusing a key with different input returns 409. Unknown IDs return 404. Size ranges from 1 to 100. Payloads are limited to 16 KiB after JSON serialization. SHA256 accepts text and SLEEP accepts an integer ms from 0 through 500.

Run `python scripts/check.py` with Python 3.10+ against a running demo stack. This creates real rows, including intentional failures. Omit -Demo on both services to disable TEST_FAILURE submissions. The demo modes are permanent, transient and exhaust.

## Design and recovery

PostgreSQL commits the task and event together. The publisher locks due batches with SKIP LOCKED and waits for broker confirmation before marking them published. A crash can produce duplicates. Each worker marks progress, locks the task row and checks its expected attempt before running the bounded handler. A crash releases the lock and the uncommitted Kafka offset allows another delivery to resume PROCESSING. Completed attempts cannot run again through a duplicate event. External effects would need their own idempotency keys.

The listener returns only after database commit. Transient failures schedule retries after at least 1, 2 and 4 seconds. The separate retry topic allows later work to overtake retries. Permanent or exhausted failures require Kafka acknowledgement on tasks.dlt before FAILED commits. DLT duplicates remain possible. Infrastructure errors block consumption until recovery. Six partitions per topic distribute work among queue-workers members.

## Operating limits

Local loopback only, no authentication, single broker and no automated retention cleanup. Long tasks would hold database locks and need a different lease design. Metrics are process-local. Health alone does not prove Kafka delivery. Check the demo script and inspect worker logs by task ID. If startup fails, check Docker health, local ports 15432 and 19092 and the application logs. See the [benchmark method and results](docs/benchmark.md).


## Verification

Run `mvn verify` from the root with Java 21, Maven and Docker running. Maven packages both applications before the integration module launches temporary JVMs with Testcontainers Kafka and PostgreSQL. No shared Compose database is needed for these tests. Use a sequential reactor build. The integration suite reads the packaged application jars from sibling modules.

- `mvn test` runs the fast validation and handler tests.
- [QueueIT](integration/src/test/java/dev/queue/QueueIT.java) checks REST responses, concurrent key reuse, SHA-256, retries, dead letters, process crashes, duplicate delivery and partition sharing. Its database triggers exist only in the disposable test database. Logs and Failsafe reports are under integration/target.
- [Benchmark](docs/benchmark.md) describes the 100 and 1,000 task workloads. Run `python scripts/benchmark.py` on the separately started local stack.

## How to explain the design

Consider a report export. A client requests a report and receives a tracking ID while work waits in Kafka. A worker can render the report later and save its location. The current handlers use word counts, hashing and short sleeps so the infrastructure can be tested without email accounts, cloud storage or paid services. A report renderer would be a new trusted handler.

REST handles submission and status queries. Kafka buffers bursts and assigns each partition to one member of the worker group at a time. Adding workers lets different partitions progress concurrently. PostgreSQL holds the durable status the client reads. The outbox closes the gap between committing a task and publishing its event. The offset is the consumer group's saved position in a partition. Saving that position after durable processing permits recovery by redelivery. A crash may cause duplicate messages, so a row lock and attempt check protect the committed result. A payment provider or email service would still need its own deduplication mechanism.

