# Vanguard

**Real-time feature engineering for ML inference.**

Vanguard takes payment transactions as events and turns them into per-user behavioural
features (how many transactions, how much money, how many currencies, over the last 1 minute,
5 minutes and 1 hour). It serves those features from an online store fast enough to sit on a
model's inference path.

```
POST transaction ──► Kafka ──► Kafka Streams (windowed aggregation) ──► Kafka ──► Redis ──► GET features
```

| | |
|---|---|
| **Language / framework** | Java 21, Spring Boot 3.2.5, Maven |
| **Streaming** | Apache Kafka 7.6 (KRaft, no ZooKeeper) + Kafka Streams |
| **Serialization** | Apache Avro + Confluent Schema Registry |
| **Online store** | Redis 7.2 (Lettuce client, pooled) |
| **Observability** | Spring Boot Actuator + Micrometer → Prometheus format |
| **Runtime** | Docker Compose (Kafka, Schema Registry, Redis) |

**Measured result** (local Docker, single client, 525 reads):
the feature read has **p99 ≤ 3.5 ms server-side** and **p99 7.98 ms client-observed**,
against a 10 ms SLO target.

---

## Table of contents

1. [What problem this solves](#1-what-problem-this-solves)
2. [High-level design (HLD)](#2-high-level-design-hld)
3. [End-to-end flow, step by step](#3-end-to-end-flow-step-by-step)
4. [Low-level design (LLD)](#4-low-level-design-lld)
5. [Data model](#5-data-model)
6. [Kafka topics, consumer groups and state](#6-kafka-topics-consumer-groups-and-state)
7. [Failure handling](#7-failure-handling)
8. [API reference](#8-api-reference)
9. [Observability](#9-observability)
10. [Running it locally](#10-running-it-locally)
11. [Configuration reference](#11-configuration-reference)
12. [Design decisions and tradeoffs](#12-design-decisions-and-tradeoffs)
13. [Known limitations](#13-known-limitations)
14. [Project structure](#14-project-structure)
15. [Roadmap](#15-roadmap)

---

## 1. What problem this solves

A fraud or risk model scoring a payment needs more than the payment itself. It needs
context: *has this user made 30 payments in the last minute? Is this amount 10× their
usual?* These are **features**, and they have two hard requirements:

1. **They must be fresh.** A feature computed in a nightly batch job is useless for a
   decision made in the next 50 ms.
2. **They must be cheap to read.** The model's latency budget is small, so fetching
   features has to take single-digit milliseconds.

Vanguard handles this by splitting the work in two:

- **Compute continuously, in the stream.** Kafka Streams keeps running per-user aggregates
  and updates them on every event.
- **Serve from memory.** The results are pushed into Redis, so a read is one in-memory
  hash lookup with no computation at request time.

This split between an **online store** (fast, recent, for inference) and an offline store
(complete history, for training) is the core idea behind production feature stores such as
Feast, Tecton and Uber's Michelangelo. Vanguard implements the online half.

---

## 2. High-level design (HLD)

```mermaid
flowchart LR
    client(["Client / upstream service"])

    subgraph app["Vanguard (Spring Boot app, port 8080)"]
        direction TB
        txnApi["TransactionController<br/>POST /api/transactions"]
        producer["TransactionProducer<br/>acks=all, idempotent"]
        topology["Kafka Streams topology<br/>TransactionTopology"]
        writer["FeatureWriter<br/>@KafkaListener"]
        store["FeatureStore"]
        featApi["FeatureController<br/>GET /api/features/{userId}"]
        metrics["Actuator + Micrometer<br/>/actuator/prometheus"]
    end

    subgraph kafka["Kafka broker (KRaft)"]
        raw[["transactions.raw<br/>3 partitions, key = userId"]]
        feat[["transactions.features<br/>3 partitions, key = userId"]]
        dlq[["transactions.dlq<br/>poison records"]]
        changelog[["changelog topics<br/>state store backups"]]
    end

    sr[("Schema Registry<br/>Avro schemas")]
    redis[("Redis<br/>features:user:{userId}")]
    rocks[("RocksDB<br/>local window stores")]

    client -- "1. POST JSON" --> txnApi
    txnApi --> producer
    producer -- "2. Avro record" --> raw
    raw -- "3. consume" --> topology
    topology <--> rocks
    rocks -. "backed up to" .-> changelog
    topology -- "4. UserFeatures" --> feat
    topology -. "bad bytes" .-> dlq
    feat -- "5. consume" --> writer
    writer --> store
    store -- "6. HSET + EXPIRE" --> redis
    client -- "7. GET" --> featApi
    featApi --> store
    store -- "8. HGETALL" --> redis

    producer -. "register / look up schema" .-> sr
    topology -. "look up schema" .-> sr
    writer -. "look up schema" .-> sr
```

### Components

| Component | Responsibility | Technology |
|---|---|---|
| **Ingestion API** | Validates incoming transactions, publishes them, and returns only after Kafka has durably stored them | Spring Web, Bean Validation |
| **Kafka** | Durable, ordered, replayable event log. Decouples ingestion from computation | Confluent cp-kafka 7.6, KRaft mode |
| **Schema Registry** | Stores Avro schemas and enforces compatibility, so producers and consumers agree on the record format | Confluent cp-schema-registry 7.6 |
| **Feature engine** | Stateful, windowed, per-user aggregation | Kafka Streams + RocksDB state stores |
| **Feature writer** | Moves computed features from Kafka into the online store | Spring Kafka `@KafkaListener` |
| **Online store** | Holds each user's latest feature vector for low-latency reads | Redis hashes |
| **Serving API** | Returns a user's feature vector plus freshness metadata | Spring Web |
| **Observability** | Latency histogram, throughput, freshness, DLQ depth, plus JVM, HTTP and Kafka metrics | Micrometer, Prometheus format |

### Why there are two hops through Kafka

The topology writes features **to a Kafka topic**, not straight into Redis. That's deliberate:

- **Decoupling.** Kafka Streams decides *what* a feature is, and the writer decides *where it
  can be read fast*. You could swap Redis for another store, or add a second region, without
  touching the topology.
- **Replay.** `transactions.features` is a durable log. If Redis is wiped, resetting the
  writer's consumer offset rebuilds the store, with no recomputation needed.
- **Fan-out.** Other consumers (an offline S3/Parquet sink, a drift detector) can subscribe
  to the same feature stream independently.

---

## 3. End-to-end flow, step by step

### 3.1 Write path: from transaction to feature

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant TC as TransactionController
    participant TP as TransactionProducer
    participant SR as Schema Registry
    participant K1 as transactions.raw
    participant KS as Kafka Streams
    participant RDB as RocksDB window store
    participant K2 as transactions.features
    participant FW as FeatureWriter
    participant R as Redis

    C->>TC: POST /api/transactions {txnId, userId, amount, currency}
    TC->>TC: @Valid TransactionRequest (400 if invalid)
    TC->>TC: Build Avro Transaction (default currency USD, timestamp now)
    TC->>TP: send(txn)
    TP->>SR: register or look up Transaction schema (cached after first call)
    TP->>K1: produce key=userId, value=Avro bytes (acks=all)
    K1-->>TP: ack with partition and offset
    TP-->>TC: CompletableFuture completes (waits up to 5 s)
    TC-->>C: 200 {status: acknowledged, partition, offset}

    Note over K1,KS: asynchronous from here on

    K1->>KS: poll record
    KS->>KS: TransactionTimestampExtractor reads the Avro event time
    loop for each window size: 1m, 5m, 1h
        KS->>RDB: fetch accumulator for (userId, window)
        KS->>KS: FeatureAccumulatorOps.add(acc, txn)
        KS->>RDB: put updated accumulator (change also goes to the changelog topic)
        KS->>K2: emit UserFeatures (key=userId, window=label)
    end
    K2->>FW: poll UserFeatures
    FW->>R: HSET features:user:{userId} {window}:{feature} ...
    FW->>R: EXPIRE features:user:{userId} 25h
```

What happens at each stage:

1. **Validate.** `TransactionRequest` is a Java record with Bean Validation annotations. A
   missing `amount` or a lowercase `currency` is rejected with **400** and a per-field
   message before anything touches Kafka.
2. **Build the Avro record.** The `Transaction` class is generated at build time from
   `src/main/avro/Transaction.avsc` by the `avro-maven-plugin`.
3. **Publish, keyed by `userId`.** The key decides the partition (`hash(key) % 3`), so every
   transaction for a user lands on the same partition in order. That ordering is what makes
   per-user aggregation correct without a reshuffle.
4. **Wait for the broker's acknowledgement.** The controller blocks on the send future for up
   to 5 seconds. `acks=all` together with `enable.idempotence=true` means a 200 response
   guarantees the record is durably written, and a producer retry can't create a duplicate.
5. **Extract event time.** Kafka Streams normally windows by the Kafka record timestamp.
   `TransactionTimestampExtractor` uses the transaction's own `timestamp` field instead, so a
   replayed or delayed event lands in the window it *happened* in.
6. **Aggregate.** For each window size, the topology loads that user's current accumulator
   from a local RocksDB window store, adds the transaction, and saves it back. Every change to
   the store is also written to a changelog topic, so the state survives a crash.
7. **Emit.** Every update produces a `UserFeatures` record on `transactions.features`. Record
   caching is disabled (`statestore.cache.max.bytes: 0`), so updates go out immediately rather
   than being batched.
8. **Write to Redis.** `FeatureWriter` consumes the record and `FeatureStore` upserts one
   window's fields into the user's hash, then refreshes the TTL.

**Latency of the write path:** a feature normally shows up in Redis within about a second of
the POST. The main delay is `commit.interval.ms: 1000`.

### 3.2 Read path: serving features

```mermaid
sequenceDiagram
    autonumber
    participant M as Model / caller
    participant FC as FeatureController
    participant FS as FeatureStore
    participant FM as FeatureMetrics
    participant R as Redis

    M->>FC: GET /api/features/user-1
    FC->>FS: read("user-1")
    FS->>FM: timeRead(...) starts the timer
    FM->>R: HGETALL features:user:user-1
    R-->>FM: field/value map (one round trip)
    FM->>FM: stop the timer and record it in the vanguard.feature.read histogram
    FS->>FS: parse: "5m:txn_count" becomes vector["txn_count_5m"]
    FS->>FS: compute ageSeconds = now - computed_at for each window
    alt hash exists
        FS-->>FC: Optional.of(FeatureVector)
        FC-->>M: 200 {userId, vector, windows, featureCount}
    else hash missing or expired
        FS-->>FC: Optional.empty()
        FC-->>M: 404 {error: no_features}
    end
```

A full feature vector costs **one Redis round trip** no matter how many features exist,
because all of a user's features live in one hash. No aggregation happens at read time.

---

## 4. Low-level design (LLD)

### 4.1 Class diagram

```mermaid
classDiagram
    direction LR

    class TransactionController {
        -TransactionProducer producer
        +publish(TransactionRequest) ResponseEntity
    }
    class TransactionRequest {
        <<record>>
        +String txnId
        +String userId
        +Double amount
        +String currency
        +Long timestamp
    }
    class TransactionProducer {
        -KafkaTemplate kafkaTemplate
        -String topic
        +send(Transaction) CompletableFuture
    }
    class GlobalExceptionHandler {
        <<RestControllerAdvice>>
        +onValidationFailure() 400
        +onUnreadableBody() 400
        +onAckTimeout() 504
        +onPublishFailure() 502
        +onInterrupted() 503
    }

    class TransactionTopology {
        <<Configuration>>
        -List~WindowSpec~ WINDOWS
        -Duration grace
        +transactionFeaturePipeline(StreamsBuilder) KStream
        ~build(StreamsBuilder) KStream
        -aggregate(...)
        -toUserFeatures(...) UserFeatures
    }
    class FeatureAccumulatorOps {
        <<utility>>
        +empty()$ FeatureAccumulator
        +add(FeatureAccumulator, Transaction)$ FeatureAccumulator
    }
    class TransactionTimestampExtractor {
        +extract(ConsumerRecord, long) long
    }
    class DlqDeserializationExceptionHandler {
        -Producer producer
        -String dlqTopic
        -AtomicLong ROUTED$
        +configure(Map)
        +handle(...) CONTINUE
        +routedCount()$ long
    }
    class SerdeFactory {
        <<utility>>
        +specific(String)$ SpecificAvroSerde
    }

    class FeatureWriter {
        -FeatureStore store
        +onFeatures(UserFeatures)
    }
    class FeatureStore {
        -StringRedisTemplate redis
        -FeatureMetrics metrics
        -String keyPrefix
        -Duration ttl
        +write(UserFeatures)
        +read(String) Optional~FeatureVector~
        -parse(...) FeatureVector
    }
    class FeatureVector {
        <<record>>
        +String userId
        +Map~String,Double~ vector
        +Map~String,WindowMeta~ windows
        +int featureCount
    }
    class FeatureMetrics {
        -Timer readTimer
        -Counter writeCounter
        -AtomicLong lastComputedAtMillis
        +timeRead(Supplier) T
        +recordWrite(Instant)
    }
    class FeatureController {
        -FeatureStore store
        +get(String) ResponseEntity
    }

    class KafkaTopicsConfig {
        <<Configuration>>
        +rawTransactionsTopic() NewTopic
        +featuresTopic() NewTopic
        +deadLetterTopic() NewTopic
    }
    class KafkaStreamsConfig {
        <<Configuration>>
        +streamsResiliencyConfigurer() REPLACE_THREAD
    }
    class TransactionConsumer {
        <<optional debug tap>>
        +consume(Transaction)
    }

    TransactionController --> TransactionRequest : validates
    TransactionController --> TransactionProducer : publishes via
    TransactionTopology --> FeatureAccumulatorOps : aggregates with
    TransactionTopology --> TransactionTimestampExtractor : event time
    TransactionTopology --> SerdeFactory : builds serdes
    FeatureWriter --> FeatureStore : write
    FeatureController --> FeatureStore : read
    FeatureStore --> FeatureMetrics : times reads, counts writes
    FeatureStore --> FeatureVector : returns
    FeatureMetrics ..> DlqDeserializationExceptionHandler : reads routedCount
```

### 4.2 Package layout and responsibilities

| Package | Class | What it does |
|---|---|---|
| `api` | `TransactionController` | `POST /api/transactions`. Maps the request to an Avro `Transaction` and blocks until the broker acknowledges |
| | `TransactionRequest` | Typed request body with Bean Validation rules |
| | `FeatureController` | `GET /api/features/{userId}`. Returns 200 with the vector, or 404 |
| | `GlobalExceptionHandler` | Maps failures to HTTP codes: 400 (caller's fault), 502/504 (Kafka's fault), 503 |
| `kafka` | `TransactionProducer` | Thin wrapper over `KafkaTemplate`. Keys every record by `userId` |
| | `TransactionConsumer` | Optional debug tap on `transactions.raw`. Off unless `vanguard.debug-tap.enabled=true` |
| `streams` | `TransactionTopology` | Builds the Kafka Streams graph: three windowed aggregations into one output topic |
| | `FeatureAccumulatorOps` | Pure functions: `empty()` and `add(acc, txn)`. Returns new objects and never mutates |
| | `TransactionTimestampExtractor` | Uses the Avro `timestamp` as event time. Falls back to partition time |
| | `DlqDeserializationExceptionHandler` | Sends undecodable records to `transactions.dlq` with origin headers, then continues |
| | `SerdeFactory` | Builds a Schema-Registry-aware `SpecificAvroSerde` for each type |
| `features` | `FeatureWriter` | `@KafkaListener` on `transactions.features` → `FeatureStore.write` |
| | `FeatureStore` | Redis layout, writes, reads and parsing. The only class that talks to Redis |
| | `FeatureVector` | The response shape: a flat `vector` plus `windows` freshness metadata |
| | `FeatureMetrics` | Custom meters: read timer, write counter, freshness gauge, DLQ gauge |
| `config` | `KafkaTopicsConfig` | `NewTopic` beans. The topics are declared here, not auto-created |
| | `KafkaStreamsConfig` | `@EnableKafkaStreams`, the uncaught-exception policy and a state-transition logger |

### 4.3 Kafka Streams topology

```mermaid
flowchart TB
    src["Source: transactions-source<br/>topic transactions.raw<br/>Consumed: String key, Avro Transaction<br/>TimestampExtractor = event time"]

    src --> g1["groupByKey<br/>(group-1m)"]
    src --> g5["groupByKey<br/>(group-5m)"]
    src --> gh["groupByKey<br/>(group-1h)"]

    g1 --> w1["windowedBy<br/>TimeWindows 1m, grace 30s"]
    g5 --> w5["windowedBy<br/>TimeWindows 5m, grace 30s"]
    gh --> wh["windowedBy<br/>TimeWindows 1h, grace 30s"]

    w1 --> a1["aggregate<br/>store: vanguard-features-1m"]
    w5 --> a5["aggregate<br/>store: vanguard-features-5m"]
    wh --> ah["aggregate<br/>store: vanguard-features-1h"]

    a1 --> m1["toStream → map<br/>Windowed key → userId<br/>accumulator → UserFeatures"]
    a5 --> m5["toStream → map"]
    ah --> mh["toStream → map"]

    m1 --> s1["Sink: features-sink-1m"]
    m5 --> s5["Sink: features-sink-5m"]
    mh --> sh["Sink: features-sink-1h"]

    s1 --> out[["transactions.features"]]
    s5 --> out
    sh --> out

    a1 -.-> c1[["vanguard-streams-vanguard-features-1m-changelog"]]
    a5 -.-> c5[["...-5m-changelog"]]
    ah -.-> ch[["...-1h-changelog"]]
```

- **One source, three branches.** Each window size has its own state store and emits
  independently, and all three write to the same output topic. The `window` field
  (`1m` / `5m` / `1h`) tells the records apart.
- **`groupByKey`, not `groupBy`.** The record key is already `userId`, so no repartition
  topic is created.
- **Grace period of 30 seconds.** An event up to 30 s late (by event time) is still added to
  its window. Anything later than that is dropped by Kafka Streams.
- **Parallelism.** There are 3 input partitions, so 3 stream tasks, spread across
  `num.stream.threads: 2`.

### 4.4 Inside the aggregation

```mermaid
flowchart LR
    acc0["FeatureAccumulator<br/>count=0, sum=0<br/>max=null, min=null<br/>currencies=[]"]
    t1(["txn: 250.50 USD"])
    acc1["count=1, sum=250.5<br/>max=250.5, min=250.5<br/>currencies=[USD]"]
    t2(["txn: 420.50 EUR"])
    acc2["count=2, sum=671.0<br/>max=420.5, min=250.5<br/>currencies=[USD, EUR]"]
    out["UserFeatures<br/>txnCount=2, amountSum=671.0<br/>amountAvg=335.5<br/>distinctCurrencies=2"]

    acc0 -- "add()" --> acc1
    t1 --> acc1
    acc1 -- "add()" --> acc2
    t2 --> acc2
    acc2 -- "toUserFeatures()" --> out
```

The accumulator stores **sum and count, not average**. An average can't be updated from
just the old average and a new value, but sum and count can, and the average is derived when
the record is emitted. Min and max start as `null` rather than 0 so that the first
transaction sets them correctly.

---

## 5. Data model

### 5.1 Avro schemas (`src/main/avro/`)

**`Transaction`**: the input event, on `transactions.raw`.

| Field | Type | Notes |
|---|---|---|
| `txnId` | string | |
| `userId` | string | Also used as the Kafka key |
| `amount` | double | |
| `currency` | string | Default `USD` |
| `timestamp` | long, `timestamp-millis` | **Event time**, used for windowing |

**`FeatureAccumulator`**: the internal state in each window store. Never leaves the topology.

| Field | Type |
|---|---|
| `count` | long |
| `sum` | double |
| `max`, `min` | nullable double |
| `currencies` | array of string (distinct values) |
| `lastTxnAt` | nullable `timestamp-millis` |

**`UserFeatures`**: the output, on `transactions.features`. One record per (user, window) update.

| Field | Type | Notes |
|---|---|---|
| `userId` | string | |
| `window` | string | `1m`, `5m` or `1h` |
| `windowStart`, `windowEnd` | `timestamp-millis` | Tumbling-window boundaries, aligned to the clock |
| `txnCount` | long | |
| `amountSum`, `amountAvg`, `amountMax`, `amountMin` | double | Rounded to 2 decimal places |
| `distinctCurrencies` | int | |
| `lastTxnAt` | nullable `timestamp-millis` | On the topic, but not currently stored in Redis |
| `computedAt` | `timestamp-millis` | Wall-clock time of emission. Used for freshness |

### 5.2 Redis layout

One **hash** per user. Field names are `{window}:{feature}`.

```
KEY   features:user:user-1          (TTL 25h, refreshed on every write)
├── 1m:txn_count            "1"
├── 1m:amount_sum           "3.0"
├── 1m:amount_avg           "3.0"
├── 1m:amount_max           "3.0"
├── 1m:amount_min           "3.0"
├── 1m:distinct_currencies  "1"
├── 1m:window_start         "1796073360000"
├── 1m:window_end           "1796073420000"
├── 1m:computed_at          "1796073373891"
├── 5m:...                  (same 9 fields)
└── 1h:...                  (same 9 fields)
```

Why this shape:

- **One hash per user** means the whole vector comes back in one `HGETALL`, one network round trip.
- **Fields per window** mean the three windows update independently with `HSET`, with no
  read-modify-write and no races between them.
- **Last write wins is safe here.** All of a user's updates arrive in order on one partition,
  consumed by one consumer, so a later write is never older than the one it replaces.
- **TTL** stops inactive users from piling up. A missing key means "no recent activity".

Inspect it directly:

```powershell
docker exec vanguard-redis redis-cli KEYS "features:user:*"
docker exec vanguard-redis redis-cli HGETALL features:user:user-1
docker exec vanguard-redis redis-cli TTL features:user:user-1
```

---

## 6. Kafka topics, consumer groups and state

### 6.1 Topics

| Topic | Partitions | Key | Retention | Created by |
|---|---|---|---|---|
| `transactions.raw` | 3 | `userId` | 7 days | `KafkaTopicsConfig` |
| `transactions.features` | 3 | `userId` | 7 days | `KafkaTopicsConfig` |
| `transactions.dlq` | 1 | original key bytes | 30 days | `KafkaTopicsConfig` |
| `vanguard-streams-vanguard-features-{1m,5m,1h}-changelog` | 3 | windowed key | compacted | Kafka Streams |
| `_schemas` | 1 | | | Schema Registry |
| `__consumer_offsets` | 50 | | | Kafka |

`transactions.features` is **not compacted** on purpose. Its key is `userId`, but each user
emits a separate record per window, so compaction would keep only the latest window and drop
the other two.

### 6.2 Consumer groups

```mermaid
flowchart LR
    raw[["transactions.raw"]]
    feat[["transactions.features"]]

    raw --> g1["vanguard-streams<br/>(Kafka Streams app)"]
    raw -.-> g3["vanguard-debug-tap<br/>(off by default)"]
    feat --> g2["vanguard-feature-writer<br/>(FeatureWriter → Redis)"]
```

Each consumer group tracks its own offsets and receives **its own full copy** of the topic.
If the feature writer falls behind, feature computation isn't affected, and the reverse is
also true.

### 6.3 State

| Where | What | Survives a restart? |
|---|---|---|
| RocksDB, under `./target/kafka-streams/vanguard-streams/` | The three window stores (accumulators) | Yes. Restored from the changelog topics if the local files are lost |
| Changelog topics | Every change to the window stores | Yes (Kafka) |
| Redis | The latest feature vector per user | **No.** Persistence is off (`--appendonly no --save ""`). It can be rebuilt by replaying `transactions.features` |

---

## 7. Failure handling

```mermaid
flowchart TB
    req["POST /api/transactions"] --> v{"Valid body?"}
    v -- "no" --> e400["400 validation_failed<br/>or malformed_json"]
    v -- "yes" --> send["KafkaTemplate.send(...).get(5s)"]
    send --> r{"Outcome"}
    r -- "acked" --> ok["200 acknowledged"]
    r -- "timeout" --> e504["504 broker_ack_timeout<br/>safe to retry with same txnId"]
    r -- "send failed" --> e502["502 publish_failed"]

    rec["Record on transactions.raw"] --> d{"Deserializes?"}
    d -- "no" --> dlq["DLQ handler<br/>raw bytes + origin headers → transactions.dlq<br/>vanguard.dlq.records += 1<br/>CONTINUE"]
    d -- "yes" --> ts{"Event time present?"}
    ts -- "no" --> pt["Fall back to partition time<br/>+ WARN log"]
    ts -- "yes" --> late{"Within window + 30s grace?"}
    pt --> late
    late -- "no" --> drop["Dropped by Kafka Streams<br/>(late record)"]
    late -- "yes" --> agg["Aggregated"]

    agg --> crash{"Unexpected exception<br/>on a stream thread?"}
    crash -- "yes" --> rt["REPLACE_THREAD<br/>other partitions keep running"]
```

| Failure | Behaviour | Why |
|---|---|---|
| Invalid request body | **400** with a message per field | The caller can fix it. It used to be a bare 500 |
| Broker doesn't ack in 5 s | **504**. Retry is safe | Idempotent producer plus the same `txnId` |
| Publish fails | **502** | The record definitely didn't reach the topic |
| Poison record on the input topic | Sent to `transactions.dlq` with its origin topic, partition, offset and error in headers. The stream continues | The default (`LogAndFail`) would kill the thread, and it would hit the same record again after every restart |
| Missing event time | Falls back to partition time (never wall-clock time) | A bad record shouldn't push stream time forward and close windows early |
| Uncaught exception in a stream thread | `REPLACE_THREAD` | The default `SHUTDOWN_CLIENT` would take down the whole app |
| Redis empty after a restart | Features come back on the next event. A full rebuild means replaying `transactions.features` | The online store is a cache of the stream, not the source of truth |

**Delivery guarantee:** `at_least_once`. A crash can cause a feature update to be written
to Redis twice, but `HSET` with the same values is idempotent, so the result is identical.
Exactly-once (`exactly_once_v2`) would add transaction overhead for no visible benefit
here. Changing it is a single config line.

---

## 8. API reference

### `POST /api/transactions`

Publishes one transaction. Returns only after Kafka has acknowledged it.

```json
{
  "txnId": "t-001",
  "userId": "user-1",
  "amount": 250.50,
  "currency": "USD",
  "timestamp": 1796073373000
}
```

| Field | Required | Rule |
|---|---|---|
| `txnId` | yes | not blank |
| `userId` | yes | not blank. This is the partition key |
| `amount` | yes | greater than 0 |
| `currency` | no | 3 uppercase letters. Default `USD` |
| `timestamp` | no | epoch milliseconds. Default is now. A timestamp older than the window plus 30 s grace is dropped by the topology |

**200**
```json
{ "status": "acknowledged", "txnId": "t-001", "userId": "user-1",
  "topic": "transactions.raw", "partition": 2, "offset": 41 }
```

**400**
```json
{ "error": "validation_failed", "detail": { "amount": "amount is required" } }
```

### `GET /api/features/{userId}`

Returns the user's current feature vector.

**200**
```json
{
  "userId": "user-1",
  "vector": {
    "amount_avg_1h": 253.63, "amount_avg_1m": 3, "amount_avg_5m": 254.67,
    "amount_max_1h": 420.5,  "amount_max_1m": 3, "amount_max_5m": 420.5,
    "amount_min_1h": 3,      "amount_min_1m": 3, "amount_min_5m": 3,
    "amount_sum_1h": 1014.5, "amount_sum_1m": 3, "amount_sum_5m": 764,
    "distinct_currencies_1h": 2, "distinct_currencies_1m": 1, "distinct_currencies_5m": 2,
    "txn_count_1h": 4, "txn_count_1m": 1, "txn_count_5m": 3
  },
  "windows": {
    "1h": { "windowStart": "2026-11-30T21:00:00Z", "windowEnd": "2026-11-30T22:00:00Z",
            "computedAt": "2026-11-30T21:16:13.894Z", "ageSeconds": 26 },
    "1m": { "windowStart": "2026-11-30T21:16:00Z", "windowEnd": "2026-11-30T21:17:00Z",
            "computedAt": "2026-11-30T21:16:13.891Z", "ageSeconds": 26 },
    "5m": { "windowStart": "2026-11-30T21:15:00Z", "windowEnd": "2026-11-30T21:20:00Z",
            "computedAt": "2026-11-30T21:16:13.893Z", "ageSeconds": 26 }
  },
  "featureCount": 18
}
```

- `vector` is a flat `<feature>_<window>` map of numbers, which is the shape a model takes as input.
- `windows` says which window each value comes from and how old it is (`ageSeconds`). A
  `txn_count_1m` of 1 means something different 2 seconds into a window than 55 seconds in.

**How to read the example above:** 4 transactions were sent. The first, for 250.50, came
before 21:15, so it falls in the 1h window but not the 5m one:
1014.5 − 764 = 250.5.

**404**: no features for this user. Either they have no transactions, or their key expired.
```json
{ "error": "no_features", "userId": "nobody", "detail": "No features in the online store for this user. ..." }
```

### Actuator

| Endpoint | Purpose |
|---|---|
| `/actuator/health` | Health check: up/down, including Redis connectivity |
| `/actuator/metrics` | List of metric names (JSON) |
| `/actuator/metrics/{name}` | One metric (JSON), for example `vanguard.feature.read` |
| `/actuator/prometheus` | Every metric in Prometheus text format |

---

## 9. Observability

### Custom metrics (`FeatureMetrics`)

| Metric (Prometheus name) | Type | What it tells you |
|---|---|---|
| `vanguard_feature_read_seconds` | Timer with a histogram (+ SLO buckets at 1, 5, 10, 25, 50 ms) | Latency of the Redis read on its own. The source of p50/p95/p99 |
| `vanguard_features_written_total` | Counter | Feature records written to Redis. A flat line means the pipeline has stalled |
| `vanguard_feature_freshness_seconds` | Gauge | Seconds since the newest feature was computed. Catches "fast but stale" |
| `vanguard_dlq_records` | Gauge | Poison records since startup. Non-zero means data is being dropped |

Freshness matters because a latency dashboard can't tell "fast and correct" from "fast and
three hours old". This metric can.

### Reading the latency histogram

The buckets are cumulative counts. Each `le` (less-than-or-equal) bucket includes all the
smaller ones:

```
vanguard_feature_read_seconds_bucket{le="0.001"}        0     ← no read under 1 ms
vanguard_feature_read_seconds_bucket{le="0.001747626"}  363
vanguard_feature_read_seconds_bucket{le="0.003495251"}  521   ← 521/525 = 99.2% ≤ 3.5 ms → p99 ≤ 3.5 ms
vanguard_feature_read_seconds_bucket{le="0.005"}        523
vanguard_feature_read_seconds_count                     525
vanguard_feature_read_seconds_sum                       0.98  ← mean = 0.98 / 525 = 1.88 ms
```

To find a percentile, take the smallest bucket whose count reaches that fraction of `_count`.

### Measured results

| | p50 | p95 | p99 | mean |
|---|---|---|---|---|
| **Server-side** (Redis read only) | ≤ 1.75 ms | ≤ 2.45 ms | **≤ 3.5 ms** | 1.88 ms |
| **Client-observed** (HTTP + PowerShell) | 3.47 ms | 5.60 ms | **7.98 ms** | 3.87 ms |

Setup: a laptop with all services in local Docker, one sequential client, 25 warm-up reads
plus 500 measured reads (`scripts\load-test.ps1`). The roughly 4 ms gap between the two
p99s is HTTP and client overhead. These numbers show the design is fast. They are **not** a
production capacity test: there was no concurrency and no network hop between hosts.

---

## 10. Running it locally

### Prerequisites

- Java 21, Maven 3.9+
- Docker Desktop
- Windows PowerShell (the scripts are PowerShell. On macOS or Linux, use `pwsh` or run the
  equivalent `curl` commands)

### Start the infrastructure

```powershell
docker compose up -d
docker compose ps        # wait until all three show (healthy)
```

| Container | Port(s) | Purpose |
|---|---|---|
| `vanguard-kafka` | 9092 (host), 29092 (container network), 9093 (KRaft controller) | Broker + controller in one process |
| `vanguard-schema-registry` | 8081 | Avro schemas |
| `vanguard-redis` | 6379 | Online feature store (256 MB, LRU eviction, no persistence) |

Kafka advertises **two listeners**. `localhost:9092` is for the app on your machine.
`vanguard-kafka:29092` is for Schema Registry inside the Docker network, where `localhost`
would refer to the Schema Registry container itself.

### Build and run the app

```powershell
mvn clean compile          # also generates the Avro classes into target/generated-sources
mvn spring-boot:run        # or run VanguardApplication from IntelliJ
```

The app is ready when the log shows both of these:

```
Started VanguardApplication in ... seconds
Kafka Streams state REBALANCING -> RUNNING
```

On startup the app creates `transactions.raw`, `transactions.features` and
`transactions.dlq` if they don't exist.

### Try it

```powershell
# send a transaction
curl.exe -X POST http://localhost:8080/api/transactions `
  -H "Content-Type: application/json" `
  -d '{\"txnId\":\"t-001\",\"userId\":\"user-1\",\"amount\":250.50,\"currency\":\"USD\"}'

# read the features (about a second later)
curl.exe http://localhost:8080/api/features/user-1
```

PowerShell tip: use `curl.exe`, not `curl`, because `curl` is an alias for `Invoke-WebRequest`.
Postman works too.

### Scripts (`scripts/`)

| Script | What it does | Needs the app running? |
|---|---|---|
| `seed.ps1 [-Count 30] [-Users 3]` | Posts random transactions (10–5000, USD/EUR/GBP/INR) spread across users | Yes |
| `load-test.ps1 [-Requests 300] [-UserId user-1]` | Warms up, then times sequential GETs and prints min/p50/p95/p99/max | Yes, and the user must have been seeded |
| `verify.ps1` | Runs the whole flow unattended: containers → build → start app → seed → read → metrics → stop. Writes results to `logs/` | **No.** It starts its own copy, so stop yours first |
| `reset-stack.ps1 [-Force]` | **Destructive.** `docker compose down -v`, deletes local Streams state, starts fresh | No |

Typical demo:

```powershell
docker compose up -d
mvn spring-boot:run                      # in another terminal, or from IntelliJ
.\scripts\seed.ps1 -Count 30 -Users 3
curl.exe http://localhost:8080/api/features/user-1
.\scripts\load-test.ps1 -Requests 500
```

### Useful Kafka commands

```powershell
# list topics
docker exec vanguard-kafka kafka-topics --bootstrap-server localhost:9092 --list

# record count per partition
docker exec vanguard-kafka kafka-get-offsets --bootstrap-server localhost:9092 --topic transactions.raw

# consumer group lag
docker exec vanguard-kafka kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group vanguard-feature-writer

# registered schemas
curl.exe http://localhost:8081/subjects
```

### Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| Containers show `Exited (137)` or `(255)` after a reboot | No restart policy | `docker compose up -d` |
| `Failed to change permissions for the directory .\target\kafka-streams` (ERROR) | Kafka Streams tries to set POSIX permissions, which Windows doesn't support | Harmless. Ignore it |
| `InstanceAlreadyExistsException ... vanguard-dlq-producer` | Each DLQ handler instance registers the same producer `client.id` in JMX | Harmless. See [Known limitations](#13-known-limitations) |
| GET returns 404 just after a POST | The feature hasn't been committed yet (up to about 1 s) | Retry after a second |
| A POST with an old `timestamp` never shows up in features | The event is past window end + 30 s grace, so Kafka Streams drops it as late | Leave out `timestamp` or send a recent one |
| Aggregates look wrong after changing keys or partitions | Old records on the topic were keyed differently | `.\scripts\reset-stack.ps1` |
| Port 8080 already in use | Another app instance is running (IntelliJ, `verify.ps1`, a background `mvn`) | Stop the other instance |

---

## 11. Configuration reference

From `src/main/resources/application.yml`:

| Key | Value | Meaning |
|---|---|---|
| `vanguard.schema-registry-url` | `http://localhost:8081` | Used by the producer, the consumers and every Streams serde |
| `vanguard.topics.raw` / `.features` / `.dlq` | `transactions.raw` / `.features` / `.dlq` | Topic names |
| `vanguard.features.grace-seconds` | `30` | How late an event can be and still count in its window |
| `vanguard.features.redis-key-prefix` | `features:user:` | Redis key prefix |
| `vanguard.features.ttl-hours` | `25` | Redis key expiry, refreshed on every write |
| `vanguard.debug-tap.enabled` | unset (false) | Turns on the `TransactionConsumer` log tap |
| `spring.kafka.producer.acks` | `all` | Wait for all in-sync replicas |
| `spring.kafka.producer.properties.enable.idempotence` | `true` | No duplicates when the producer retries |
| `spring.kafka.streams.application-id` | `vanguard-streams` | Consumer group, and the prefix for internal topics |
| `...streams.properties.processing.guarantee` | `at_least_once` | See [Failure handling](#7-failure-handling) |
| `...streams.properties.statestore.cache.max.bytes` | `0` | Emit every update immediately (no batching) |
| `...streams.properties.commit.interval.ms` | `1000` | How often offsets are committed and output flushed |
| `...streams.properties.num.stream.threads` | `2` | Threads that share the 3 stream tasks |
| `...streams.properties.replication.factor` | `1` | Internal topics on a single-broker dev cluster |
| `...streams.properties.state.dir` | `./target/kafka-streams` | Where RocksDB is stored |
| `spring.data.redis.lettuce.pool.*` | max 16, idle 2–8 | Connection pool |
| `management.metrics.distribution.slo."[vanguard.feature.read]"` | 1, 5, 10, 25, 50 ms | Fixed histogram buckets that line up with the SLO |

---

## 12. Design decisions and tradeoffs

| Decision | Alternative | Why this one | Cost |
|---|---|---|---|
| **Redis as the online store** | Kafka Streams Interactive Queries (read the RocksDB stores directly) | Serving isn't affected by Streams rebalances and restores. Reads scale separately from compute, and any service can read Redis | An extra hop and a copy of the data |
| **Key by `userId`; `groupByKey`** | Key by `txnId`, then `groupBy(userId)` | No repartition topic and no extra network round trip per record. A user's events stay in order | A very active user makes one partition hot. With only 3 users, all keys hashed to partition 2 |
| **Tumbling windows** | Hopping (e.g. 5 m advancing every 1 m) or sliding windows | One open window per user per size, so state stays small and there's one update per event | Values reset at window boundaries. One second into a new window, the count is 1 |
| **Event time from the payload** | Kafka record timestamp (the default) | Replays, backfills and delayed events land in the right window | Very late events (past the grace period) are dropped |
| **At-least-once** | `exactly_once_v2` | The Redis write is idempotent, so duplicates don't change the result. Avoids transaction latency | A duplicate `HSET` on a crash, which is harmless |
| **Topology → Kafka → Writer → Redis** | Write to Redis inside the topology | The store can be replayed and swapped, other consumers can subscribe, and a slow Redis can't block the stream | One more topic and consumer group |
| **One Redis hash per user** | One key per feature, or one JSON blob | One `HGETALL` per read, and the windows update without a read-modify-write | All of a user's features share one TTL |
| **Store sum + count, derive avg** | Store a running average | Mathematically correct to update incrementally | None worth mentioning |
| **Immutable accumulator updates** | Mutate and return | Avoids an aliasing bug between the record cache and the store | One small object allocated per event |
| **Producer blocks until ack** | Fire-and-forget | A 200 means the record really is durable | Request latency includes the broker round trip |
| **DLQ + continue** | Log and fail (default), or log and continue | One bad record can't stop processing, and the evidence is kept | The DLQ has to be monitored (`vanguard_dlq_records`) |
| **Avro + Schema Registry** | JSON | Compact binary, typed generated classes, schema compatibility enforced | One more service to run |

---

## 13. Known limitations

- **Hot partition with few users.** With 3 users, every key hashed to partition 2, so only
  one of the 3 stream tasks did any work. That's expected behaviour of hash partitioning, and
  it evens out with more users. At real scale, a single heavy user would need key salting
  plus a second aggregation pass.
- **Window-boundary reset.** Tumbling windows make `txn_count_1m` drop back to 1 at each
  minute boundary. Between events, Redis keeps the last value from the previous window,
  so check `ageSeconds` and `windowEnd`.
- **`lastTxnAt` isn't served.** It's computed and published on `transactions.features`, but
  `FeatureStore` doesn't write it to Redis.
- **DLQ producer `client.id`.** Every handler instance uses the same `client.id`, so startup
  logs a harmless `InstanceAlreadyExistsException` from JMX. The fix is a unique id per instance.
- **Redis isn't persistent.** After a Redis restart, features come back as new events arrive.
  A full rebuild needs a replay of `transactions.features` from offset 0.
- **Tests.** The only test is a context-load test (it needs no broker, so it runs in CI).
  There are no `TopologyTestDriver` tests for the windowing logic yet.
- **Single broker, replication factor 1.** Fine for development, not fault-tolerant.

---

## 14. Project structure

```
vanguard/
├── docker-compose.yml                 Kafka (KRaft), Schema Registry, Redis
├── pom.xml                            Dependencies + avro-maven-plugin
├── scripts/
│   ├── seed.ps1                       Generate test transactions
│   ├── load-test.ps1                  Read-latency percentiles
│   ├── verify.ps1                     Unattended end-to-end check → logs/
│   └── reset-stack.ps1                Wipe everything and start clean
└── src/
    ├── main/
    │   ├── avro/
    │   │   ├── Transaction.avsc       Input event
    │   │   ├── FeatureAccumulator.avsc  Window state
    │   │   └── UserFeatures.avsc      Output feature record
    │   ├── java/com/vanguard/
    │   │   ├── VanguardApplication.java
    │   │   ├── api/                   REST controllers, request DTO, error mapping
    │   │   ├── config/                Topic declarations, Streams runtime config
    │   │   ├── kafka/                 Producer, optional debug-tap consumer
    │   │   ├── streams/               Topology, aggregation ops, timestamp extractor, DLQ handler, serdes
    │   │   └── features/              Redis writer/store, response model, metrics
    │   └── resources/application.yml
    └── test/java/com/vanguard/
        └── VanguardApplicationTests.java   Context loads with no broker needed
```

---

## 15. Roadmap

| # | Phase | Status |
|---|---|---|
| 1 | Spring Boot skeleton + Actuator health | ✅ |
| 2 | Kafka in Docker (KRaft) + produce/consume round trip | ✅ |
| 3 | Avro + Confluent Schema Registry | ✅ |
| 4 | Kafka Streams windowed aggregations | ✅ verified end to end |
| 5 | Redis online store + feature read API | ✅ verified end to end, p99 measured |
| 6 | S3 + Parquet offline store (LocalStack) for training data | ⬜ planned |
| 7 | PostgreSQL feature registry + online/offline consistency checker | ⬜ planned |
| 8 | Count-Min Sketch drift detection (KL divergence against a 7-day baseline) | ⬜ planned |
| 9 | Model serving + A/B canary routing | ⬜ planned |
| 10 | Prometheus + Grafana dashboards | ⬜ planned (the metrics endpoint already exists) |
| 11 | `TopologyTestDriver`, Testcontainers, JMeter load tests | ⬜ planned |

---

*Built as a learning and portfolio project. Development was sped up with AI assistance
(Claude). The design decisions and tradeoffs above are documented so that each one can be
explained and defended.*
