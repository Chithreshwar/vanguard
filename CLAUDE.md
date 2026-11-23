# CLAUDE.md — Vanguard

> Project-context file for Claude Code. Read this fully at the start of every session
> before proposing any plan, writing any code, or renumbering anything.
> Last updated: 10 Aug 2026.

---

## 0. Read this first — non-negotiable rules

1. **The 11-phase roadmap in §5 is canonical.** Do not renumber, merge, collapse, or
   re-scope phases. If you think a phase is wrong, say so explicitly as a *proposal*
   and wait for a decision. Never silently rewrite the plan.
2. **Teach why before how.** Conceptual model first, code second. Every step starts
   with an explanation of what the concept is and why it exists, then the code.
3. **Small verifiable steps.** One logical chunk per message. After each chunk, stop
   and wait for me to paste real terminal output (compile result, logs, curl response)
   before continuing. No "looks good, trust me."
4. **Ask "ready to move on?"** before every new step so I can raise doubts about the
   current or previous one.
5. **State phase progress in every response**, e.g. `Phase 4 — step 5 of 6`.
6. **Do not batch the whole remaining project into one plan document.** I am learning
   this stack, not shipping it against a deadline.
7. **Do not run the app before a topology exists** for the phase in question.
8. **Do not open or assume Cursor.** IntelliJ IDEA Community is the primary IDE.
   Never run IntelliJ and Cursor simultaneously.

### Message format I expect for a build step

1. Why-explanation (concept before code)
2. Ready-to-paste code / IntelliJ prompt
3. Verification command (exact, PowerShell-correct)
4. Explicit "do not do X" guardrails for this step

### End of every phase

I commit and push. You then produce an **Interview Prep Card** covering:
what we built · core concepts · decisions made and the tradeoffs · likely interview
questions with model answers · sharp edges and gotchas.

---

## 1. What Vanguard is

A **real-time feature engineering system for ML inference**. Portfolio project
targeting SDE2 level, with a second goal of genuinely learning
Java / Spring Boot / Kafka concepts through incremental construction.

Ingests payment/user/order events through Kafka → computes windowed aggregations and
statistical features via Kafka Streams → serves features from Redis at sub-10ms →
persists historical features to S3/Parquet for batch training → observable via
Prometheus and Grafana.

**Target SLO:** under 50ms end-to-end inference.

---

## 2. Tech stack (confirmed — do not substitute without asking)

| Layer | Choice |
|---|---|
| Language | Java 21 |
| Framework | Spring Boot 3.2.5 |
| Build | Maven |
| Stream processing | Apache Kafka 7.6 + Kafka Streams |
| Kafka hosting | Local Kafka in KRaft mode (dev); AWS MSK (stretch) |
| Serialization | Apache Avro + Confluent Schema Registry |
| Online store | **Redis** (sub-10ms feature reads) |
| Offline store | AWS S3 + Apache Parquet (LocalStack locally) |
| Metadata DB | PostgreSQL (feature registry, consistency log) |
| Model inference | AWS SageMaker, or Ollama locally for zero cost |
| Cold start | AWS Lambda (backfill Redis from S3) |
| Observability | Micrometer + Prometheus + Grafana |
| Testing | JUnit 5, Mockito, Testcontainers, TopologyTestDriver |
| Load testing | JMeter |
| Deployment | Docker Compose (local), EKS manifest (stretch) |

### Explicitly NOT in scope

- ❌ Apache Flink — Kafka Streams is sufficient and simpler
- ❌ DynamoDB — Redis is faster for the <10ms SLO
- ❌ Frontend dashboard — this is a pure backend signal
- ❌ Real-time model training — serving only
- ❌ Apache Spark — overkill

---

## 3. Environment (verified working)

- **OS:** Windows 11, PowerShell
- **Project path:** `E:\SDE2 projects\vanguard`
- **Java:** 21.0.10 LTS
- **Maven:** 3.9.12, local repo relocated to `E:\Maven\repository` via `settings.xml`
- **Docker:** v29.2.1, data relocated to `E:\Docker\wsl\data\`
- **IDE:** IntelliJ IDEA Community
- **Git:** https://github.com/Chithreshwar/vanguard — branch `main`

### Running containers

- `vanguard-kafka` (Confluent cp-kafka 7.6.0) — ports 9092 (host) + 29092 (internal), KRaft, dual-listener
- `vanguard-schema-registry` (Confluent cp-schema-registry 7.6.0) — port 8081

### Topics

`transactions.raw` (1 partition — see debt register), `_schemas`, `__consumer_offsets`

### Consumer groups

- `vanguard-local` — the stateless `@KafkaListener` debug tap
- `vanguard-streams` — the Kafka Streams application (`application-id: vanguard-streams`)

These are **two independent consumer groups**. Each receives its own full copy of every
message on `transactions.raw`. Preserve this mental model in explanations.

### Commands (PowerShell-correct)

```powershell
mvn clean compile                 # dev loop — clean install is overkill
curl.exe -X POST http://localhost:8080/api/transactions -H "Content-Type: application/json" -d '{...}'
docker compose up -d
docker compose ps
```

---

## 4. Environment gotchas — already solved, do not re-litigate

- **PowerShell:** use `curl.exe` explicitly. Bare `curl` aliases `Invoke-WebRequest`.
- **PowerShell:** Maven `-Dkey=value` args containing commas must be double-quoted.
- **PowerShell:** `Invoke-RestMethod` hides response bodies on error — wrap in
  try/catch and read `$_.ErrorDetails.Message`.
- **Schema Registry cannot reach Kafka via `localhost`.** The dual-listener setup is
  required: `PLAINTEXT` on 9092 for the host, `PLAINTEXT_INTERNAL` on
  `vanguard-kafka:29092` for container-to-container.
- **Avro logical types** must be nested inside the `type` object, not siblings of it.
- **Docker Desktop:** `docker-desktop-data` distro no longer exists in recent
  versions — relocate via the GUI's "Disk image location" setting, not WSL export.
- **IntelliJ** must be pointed at the moved Maven repo via `settings.xml`.

---

## 5. Canonical roadmap — 11 phases

**These numbers are fixed. "Phase 5" always means Redis.**

| # | Phase | Status |
|---|---|---|
| 1 | Spring Boot skeleton + actuator health endpoint | ✅ shipped — `dd709f7` |
| 2 | Kafka in Docker (KRaft) + produce/consume round-trip | ✅ shipped — `6b6c909` |
| 3 | Avro + Confluent Schema Registry | ✅ shipped — `a713cfa` |
| 4 | **Kafka Streams windowed aggregations** | 🔄 in progress — step 4 of 6, uncommitted |
| 5 | Redis online store + sub-10ms feature reads | ⬜ |
| 6 | S3 + Parquet offline store (LocalStack) | ⬜ |
| 7 | PostgreSQL feature registry + ConsistencyChecker | ⬜ |
| 8 | Count-Min Sketch drift detection | ⬜ |
| 9 | Model serving + A/B canary routing | ⬜ |
| 10 | Prometheus + Grafana observability | ⬜ |
| 11 | Testing & load testing | ⬜ |

### Phase detail

**Phase 4 — Kafka Streams windowed aggregations.** Topology reads `transactions.raw`,
computes per-`userId` windowed count / sum / avg of `amount` over tumbling and sliding
windows (1m, 5m, 1h), outputs to `transactions.features`. Introduces state stores
(RocksDB) and changelog topics.
*Concepts:* KStream vs KTable vs GlobalKTable · tumbling vs hopping vs sliding windows ·
state stores · RocksDB · changelog topics · exactly-once semantics · stream-table duality.

**Phase 5 — Redis online store.** Redis container. `FeatureWriter` consumes
`transactions.features` and writes feature vectors via `HSET`. `GET /api/features/{userId}`
reads from Redis. Measure and prove p99 sub-10ms.
*Concepts:* Redis data types · connection pooling · latency profiling · online vs offline stores.

**Phase 6 — S3 + Parquet offline store.** LocalStack. Consumer batches features and
writes hourly Parquet to S3. Verify with `aws s3 ls`.
*Concepts:* columnar vs row formats · partitioning by date/hour · schema-on-read ·
training backfill and point-in-time correctness.

**Phase 7 — Postgres feature registry.** Tables `feature_definitions`
(name, type, owner, version) and `consistency_log` (timestamp, feature, online_value,
offline_value, divergence). Service periodically compares Redis vs S3 and logs divergence.
*Concepts:* feature registries in production ML · why online/offline diverge.

**Phase 8 — Count-Min Sketch drift detection.** 4 hash functions × 2000 buckets ≈ 32KB.
In-stream approximate frequency distribution, compared against a 7-day rolling baseline
via KL-divergence. Threshold breach → drift alert.
*Concepts:* probabilistic data structures · why approximate is acceptable · KL-divergence ·
model drift · retraining triggers.

**Phase 9 — Model serving + canary routing.** `ModelRouter` loads stable + canary
versions. `POST /api/inference` returns a prediction. `canary-percentage` config drives
traffic split. `model_version` as a Prometheus label.
*Concepts:* A/B testing in ML · canary vs blue/green · traffic shaping.

**Phase 10 — Prometheus + Grafana.** Micrometer auto-export plus custom
`inference_duration` histogram, `feature_freshness` gauge, `drift_score` gauge.
Dashboard JSON checked into the repo.
*Concepts:* push vs pull · histograms vs counters vs gauges · p50/p95/p99 · SLO dashboards.

**Phase 11 — Testing & load testing.** JUnit 5 + Mockito, Testcontainers integration
tests, `TopologyTestDriver` for Streams, JMH microbenchmarks, JMeter load scenarios.
*Concepts:* test pyramid · microbenchmarking pitfalls · async-profiler and flame graphs.

> **Standing exception:** `TopologyTestDriver` tests may be written alongside Phase 4
> aggregations rather than deferred to Phase 11, because they are the only sane way to
> prove windowing correctness. Everything else in Phase 11 stays in Phase 11.

---

## 6. Current position — Phase 4, step 4 of 6

### Done

- `kafka-streams` and `kafka-streams-avro-serde:7.6.0` added to `pom.xml`
- `KafkaStreamsConfig.java` created with `@EnableKafkaStreams`
- `streams:` block added to `application.yml` with `application-id: vanguard-streams`
- `TransactionTopology.java` created — `SpecificAvroSerde`-backed `KStream` reading
  `transactions.raw` with a `peek` logger. Verified live with a POST.
- Compiles clean. **Uncommitted in the working tree.**

### Next step (step 5)

Windowed count aggregation: `groupBy(userId)` → `windowedBy(...)` → `count(Materialized...)`.
One aggregation first, verified, before expanding the feature catalogue.

### Then (step 6)

Final verification + Phase 4 Interview Prep Card.

### Full Phase 4 feature catalogue — build incrementally, not all at once

- transaction count per user over 1m / 5m / 1h windows ← **start here**
- sum, mean, max amount per user per window
- seconds since previous transaction (needs a key-value store of last-seen timestamp)
- current amount as a ratio of the user's rolling mean (velocity signal)
- distinct currency count in the last hour

---

## 7. Debt register — found by code audit, not yet fixed

Address in this order. Do not build windowed features on top of items 1–2.

| # | Where | Issue | Severity |
|---|---|---|---|
| 1 | `TransactionTopology.java:23` | Schema Registry URL hardcoded as a string literal. It already exists in `application.yml` twice — bind it from config. Blocks every environment that isn't this laptop. | HIGH |
| 2 | topology-wide | No `TimestampExtractor`. Streams uses the Kafka record timestamp and ignores the Avro `timestamp` field, so late or replayed events land in the wrong window — silently. Every windowed feature built on top inherits the bug. | HIGH |
| 3 | topology-wide | No deserialization exception handler and no dead-letter path. One malformed record kills the stream thread. | HIGH |
| 4 | topics | Auto-created with 1 partition, capping the app at a single stream task forever. Declare `NewTopic` beans; partition deliberately and key by `userId` so per-user aggregates co-partition. | MEDIUM |
| 5 | `TransactionController.java:28` | Untyped `Map` body with unchecked casts. `((Number) body.get("amount")).doubleValue()` throws NPE on a missing field and CCE on a string, both surfacing as a bare 500. No validation. | MEDIUM |
| 6 | `TransactionProducer.java:22` | Fire-and-forget send — the API returns `{"status":"sent"}` before the broker acknowledges, so a failed publish looks like success. | MEDIUM |
| 7 | `VanguardApplicationTests.java` | Only test is `contextLoads()`, and it needs a live broker + Schema Registry, so it cannot run in CI. | MEDIUM |
| 8 | `TransactionConsumer.java:14` | Reads the same topic the topology now reads. Harmless, but it is Phase 2 scaffolding — keep it deliberately as a debug tap or delete it. | LOW |
| 9 | `KafkaStreamsConfig.java:9` | Comment says "Topology will be added later." It has been added. | LOW |

---

## 8. Architectural decisions already made — do not re-open unprompted

- **Redis is the online store, not Kafka Streams Interactive Queries.** Interactive
  Queries is a legitimate alternative and worth discussing as an interview talking
  point, but Phase 5 exists to demonstrate an online feature store. Do not replace it.
- **Output topic is `transactions.features`.** If a separate `UserFeatures` Avro record
  on a `features.user` topic is proposed instead, raise it as a naming decision — do
  not just rename.
- **Model serving is Phase 9 and is not optional.** SageMaker or Ollama, not in-process
  ONNX, unless explicitly renegotiated.
- **Count-Min Sketch drift detection (Phase 8) is the most distinctive part of this
  portfolio.** It is not scope to be trimmed.

---

## 9. Definition of done for a phase

- Code compiles (`mvn clean compile`)
- Behaviour verified with real output pasted into the session
- Committed and pushed to `main`
- Interview Prep Card produced
- `CLAUDE.md` §5 status table and §6 current position updated
