# CLAUDE.md — Vanguard

> Project-context file for Claude Code. Read this at the start of every session.
> Last updated: 26 Nov 2026.

---

## 0. Current mode — wrap-up for resume

The project is in **wrap-up mode**. The goal is no longer to learn every concept step by
step. The goal is to get a **working end-to-end flow** that I can demo and put on my resume.
Development was sped up with Claude's help, and the code base is ahead of the original
step-by-step plan.

**Plans may change suddenly.** When I change direction, follow the new direction. Don't
argue for the old plan. Point out a real risk (data loss, broken build, wrong results)
once, briefly, then do what I asked.

### Working rules

1. **Bias to action.** If a task is clear, do it. Ask only when a decision is genuinely
   mine (scope, deleting data I haven't approved, pushing to git).
2. **Short explanations.** One or two lines of *why* is enough. Skip the long concept
   lessons unless I ask for them.
3. **Verify with real output.** Prefer running a command (`scripts/verify.ps1`,
   `curl.exe`, `docker compose ps`) and reading the result over saying "should work".
   When I run the app myself, ask for the relevant log lines rather than guessing.
4. **Phases are a menu, not a contract.** The numbers in §5 stay fixed so "Phase 5" always
   means Redis, but phases 6–11 are optional. I may skip, reorder or drop any of them.
   Don't start one unless I ask.
5. **Commit and push only when I ask.**
6. **IntelliJ IDEA Community is the IDE.** Don't open or assume Cursor.
7. **Resume material on request.** When I ask, produce an Interview Prep Card (what was
   built · core concepts · decisions and tradeoffs · likely questions with model answers ·
   gotchas) or resume bullet points. Be honest that the project was built with AI
   assistance. The bullets should describe what the system does and the decisions behind
   it, and I must be able to explain every one of them.

---

## 1. What Vanguard is

A **real-time feature engineering system for ML inference**.

Payment events come in over REST → Kafka (`transactions.raw`, Avro + Schema Registry) →
Kafka Streams computes per-user windowed features (1m / 5m / 1h) → `transactions.features`
→ `FeatureWriter` writes them into Redis → `GET /api/features/{userId}` serves them with a
sub-10ms target. Micrometer exposes metrics at `/actuator/prometheus`.

**Target SLO:** under 10ms p99 for a feature read from Redis.

---

## 2. Tech stack

| Layer | Choice | Status |
|---|---|---|
| Language / framework | Java 21, Spring Boot 3.2.5, Maven | in use |
| Streaming | Kafka (Confluent cp-kafka 7.6.0, KRaft) + Kafka Streams | in use |
| Serialization | Avro + Confluent Schema Registry 7.6.0 | in use |
| Online store | Redis 7.2 (Lettuce, pooled) | in use |
| Metrics | Micrometer + Prometheus registry | endpoint exposed, no Prometheus/Grafana containers yet |
| Testing | JUnit 5, kafka-streams-test-utils, Testcontainers (deps present) | minimal |
| Offline store | S3 + Parquet via LocalStack | not started (optional) |
| Metadata DB | PostgreSQL | not started (optional) |
| Model inference | SageMaker or Ollama | not started (optional) |

Out of scope: Flink, Spark, DynamoDB, frontend UI, real-time model training.

---

## 3. Environment

- **OS:** Windows 11, PowerShell. **Project path:** `E:\SDE2 projects\vanguard`
- **Java** 21.0.10 · **Maven** 3.9.12 (local repo `E:\Maven\repository` via `settings.xml`)
- **Docker** 29.9.2, data at `E:\Docker\wsl\data\`
- **Git:** https://github.com/Chithreshwar/vanguard, branch `main`

### Containers required to run the app (`docker-compose.yml`)

| Container | Ports | Needed for |
|---|---|---|
| `vanguard-kafka` | 9092 host · 29092 internal · 9093 KRaft controller | producer, Streams, feature writer |
| `vanguard-schema-registry` | 8081 | every Avro serialize/deserialize |
| `vanguard-redis` | 6379 | online feature store |

Nothing else is needed to start the app. Start the containers first, wait until all three
are healthy, then start the app.

### Topics (created by `KafkaTopicsConfig` on app start)

- `transactions.raw` — 3 partitions, **keyed by `userId`**
- `transactions.features` — 3 partitions
- `transactions.dlq` — 1 partition, poison records
- Plus Streams-internal changelog topics for the `vanguard-features-{1m,5m,1h}` stores

### Consumer groups

- `vanguard-streams` — the Kafka Streams app (`application-id`)
- `vanguard-feature-writer` — `FeatureWriter`, which reads `transactions.features` and writes Redis
- `vanguard-debug-tap` — `TransactionConsumer`, **off by default**
  (`vanguard.debug-tap.enabled=true` turns it on)

Each group gets its own full copy of the topic it reads.

### Scripts

| Script | What it does |
|---|---|
| `scripts\reset-stack.ps1 [-Force]` | **Destructive.** `docker compose down -v`, deletes `target\kafka-streams`, brings the stack back up, waits for Schema Registry |
| `scripts\verify.ps1` | Unattended end-to-end check: containers up → build → start app → seed → read features → metrics → stop. Results go to `.\logs\` (gitignored) |
| `scripts\seed.ps1` | Posts sample transactions |
| `scripts\load-test.ps1` | Simple load generator against the API |

### Commands

```powershell
docker compose up -d ; docker compose ps
mvn clean compile
mvn spring-boot:run
curl.exe -X POST http://localhost:8080/api/transactions -H "Content-Type: application/json" -d '{...}'
curl.exe http://localhost:8080/api/features/<userId>
curl.exe http://localhost:8080/actuator/health
```

---

## 4. Environment gotchas — already solved

- PowerShell: use `curl.exe`. Bare `curl` is an alias for `Invoke-WebRequest`.
- PowerShell: quote Maven `-Dkey=value` arguments that contain commas.
- PowerShell: `Invoke-RestMethod` hides error bodies. Read `$_.ErrorDetails.Message` in a catch block.
- Schema Registry reaches Kafka at `vanguard-kafka:29092`, not `localhost`, so Kafka needs both listeners.
- Avro logical types go *inside* the `type` object.
- Containers have no restart policy. After a Docker Desktop restart or reboot they show
  `Exited (137)`. Run `docker compose up -d` again.
- If topic keying or partitioning changes, old data gives silently wrong aggregates.
  Run `reset-stack.ps1` rather than migrating.

---

## 5. Roadmap

Phase numbers are fixed for reference. **Phases 6–11 are optional.**

| # | Phase | Status |
|---|---|---|
| 1 | Spring Boot skeleton + actuator | ✅ `dd709f7` |
| 2 | Kafka (KRaft) + produce/consume | ✅ `6b6c909` |
| 3 | Avro + Schema Registry | ✅ `a713cfa` |
| 4 | Kafka Streams windowed aggregations | 🟡 verified live end to end on 1 Dec 2026 (Postman + `seed.ps1`), uncommitted |
| 5 | Redis online store + feature read API | 🟡 verified live end to end on 1 Dec 2026, uncommitted. Read latency (525 reads, local Docker): server-side p99 ≤ 3.5ms, client-observed p99 7.98ms |
| 6 | S3 + Parquet offline store (LocalStack) | ⬜ optional |
| 7 | PostgreSQL feature registry + ConsistencyChecker | ⬜ optional |
| 8 | Count-Min Sketch drift detection | ⬜ optional. The most distinctive item if time allows |
| 9 | Model serving + canary routing | ⬜ optional |
| 10 | Prometheus + Grafana dashboards | ⬜ optional. Metrics endpoint already exists |
| 11 | Testing & load testing | ⬜ partial. A context test that needs no broker exists. No TopologyTestDriver tests yet |

### Features computed (per user, per window 1m / 5m / 1h, tumbling, 30s grace)

`txnCount`, `amountSum`, `amountAvg`, `amountMax`, `amountMin`, `distinctCurrencies`,
`lastTxnAt`, `windowStart`/`windowEnd`, `computedAt`. Defined in `UserFeatures.avsc` and
accumulated with the `FeatureAccumulator.avsc` record.

Not built: seconds since the previous transaction, current amount vs. rolling mean.

---

## 6. Current position

- All Phase 4 and Phase 5 code is in the working tree and **not committed** yet.
- End-to-end flow and the latency measurement were both verified on 1 Dec 2026.
- **Next:** commit and push, then decide whether any optional phase is worth adding for
  the resume.

---

## 7. Debt register

Every item from the original audit has been addressed in code. None has been checked
against a live stack yet.

| # | Issue | Fix |
|---|---|---|
| 1 | Hardcoded Schema Registry URL | Read from `vanguard.schema-registry-url` |
| 2 | No timestamp extractor | `TransactionTimestampExtractor` uses the Avro event time |
| 3 | No poison-record handling | `DlqDeserializationExceptionHandler` → `transactions.dlq`, plus a `REPLACE_THREAD` uncaught-exception handler |
| 4 | Single-partition auto-created topic | `NewTopic` beans with 3 partitions, keyed by `userId` |
| 5 | Untyped `Map` request body | `TransactionRequest` with validation + `GlobalExceptionHandler` |
| 6 | Fire-and-forget producer | `send` returns a future that completes on the broker ack (`acks=all`, idempotent) |
| 7 | `contextLoads` needs a live stack | Listeners and Streams auto-start disabled in the test |
| 8 | Duplicate consumer on the raw topic | Kept as an opt-in debug tap |
| 9 | Stale comment | Fixed |

Known gaps: no `TopologyTestDriver` tests. `DlqDeserializationExceptionHandler` registers
every instance under the same producer `client.id`, so startup logs a harmless
`InstanceAlreadyExistsException` (JMX). With only 3 users, all keys hash to one partition,
so only one Streams task does any work.

---

## 8. Architectural decisions (interview talking points)

- **Redis over Kafka Streams Interactive Queries** for serving. Online stores decouple
  serving from stream-processing restarts and rebalances. Interactive Queries is the
  alternative worth mentioning.
- **`groupByKey`, not `groupBy`.** The producer keys by `userId`, so there's no repartition
  topic. The tradeoff: a hot user becomes a hot partition.
- **Tumbling windows.** They keep state small. The tradeoff is the count resetting at each
  window boundary. Hopping windows would smooth that but multiply state.
- **At-least-once, not exactly-once.** The Redis `HSET` write is idempotent, so
  exactly-once isn't needed and its latency cost is avoided.
- **Event time from the Avro payload**, so late or replayed events land in the right window.
- **Output topic is `transactions.features`.**
