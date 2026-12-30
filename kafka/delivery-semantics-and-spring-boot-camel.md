# Kafka 4.x Delivery Semantics & Spring Boot + Apache Camel Guide

A practical catch-up guide covering what delivery semantics modern Apache Kafka clients support, what has improved across Kafka 3.x and 4.x, and how to configure **Spring Boot + Apache Camel (`camel-kafka`)** so you **never miss a message** and **never double-process a message**.

---

## Part 1: Current Apache Kafka Client Delivery Semantics

All three classic delivery semantics are supported in current Kafka 4.x clients, alongside a newer per-record queue acknowledgment model (**Share Groups**).

| Semantic | Status | Modern Client Configuration |
| :--- | :--- | :--- |
| **At-Least-Once** | **Default (end-to-end)** | Producer uses safe defaults (`acks=all`, `enable.idempotence=true`); Consumer commits offsets *after* processing (`enable.auto.commit=false` + explicit commit). |
| **At-Most-Once** | **Supported (opt-in)** | Producer sets `acks=0` (or `retries=0` with `enable.idempotence=false`), and/or Consumer commits offsets *before* processing records so crashes never replay a message. |
| **Exactly-Once (EOS)** | **Supported & Hardened** | Transactional Producer (`transactional.id`) + `sendOffsetsToTransaction(...)` + downstream Consumers using `isolation.level=read_committed` (or Kafka Streams `processing.guarantee=exactly_once_v2`). |

> **Scope Note:** Native Kafka EOS guarantees atomic **Kafka-to-Kafka** (`read-process-write`) pipelines. Writing to external databases or REST APIs still relies on **at-least-once offset commits + idempotent sinks** ("effectively-once" processing).

### What Improved in Modern Kafka Clients (3.x → 4.x)

1. **Idempotent Producer Enabled by Default (Kafka 3.0+)**
   - Older clients defaulted to `acks=1` without idempotence, risking data loss on leader failover or duplicate writes on network retries.
   - Modern `KafkaProducer` defaults to `enable.idempotence=true`, `acks=all`, `retries=Integer.MAX_VALUE`, and `max.in.flight.requests.per.connection=5`, preventing producer-to-broker duplicates out of the box.

2. **Scalable EOS v2 (KIP-447)**
   - Legacy EOS v1 required creating a separate transactional producer *per input partition*, which struggled at high partition counts (and has been removed in Kafka 4.0).
   - **EOS v2** fences zombie instances using consumer group metadata (`sendOffsetsToTransaction(offsets, consumer.groupMetadata())`), letting a single `KafkaProducer` handle transactions across all partitions assigned to a consumer.

3. **Transactions Protocol v2 & Server-Side Defense (KIP-890 — Kafka 4.0+)**
   - Legacy Kafka transactions had rare race conditions under network partitions where late-arriving batches from a timed-out transaction could leak into the *next* transaction or cause "hanging transactions" that stalled `read_committed` consumers.
   - Under `transaction.version=2` (default in Kafka 4.0+), the broker **bumps the producer epoch on every single transaction**, strictly rejecting delayed network packets from an older transaction.
   - Partition registration (`AddPartitionsToTxn`) now happens implicitly on the broker inside the first transactional `Produce` RPC, eliminating an extra client-broker network round-trip.

4. **Next-Gen Consumer Rebalance Protocol (KIP-848 — GA in Kafka 4.0)**
   - Historically, "stop-the-world" consumer group rebalances were the #1 operational trigger for duplicate processing under at-least-once semantics.
   - Setting `group.protocol=consumer` shifts rebalance coordination to the broker using incremental, asynchronous assignment deltas—unaffected partitions never pause polling.

5. **Per-Record Queue Semantics via Share Groups (KIP-932 — GA in Kafka 4.2)**
   - Traditional Consumer Groups tie delivery state to a single high-water-mark offset per partition and cap active consumers at the partition count.
   - `KafkaShareConsumer` (**Share Groups**) enables competing-consumer queue semantics over standard Kafka topics: multiple workers can read from the *same* partition concurrently and acknowledge individual records (`ACCEPT`, `RELEASE` for retry, `REJECT` to skip/DLQ, or `RENEW` processing lock).

---

## Part 2: Spring Boot + Apache Camel (`camel-kafka`) — "Never Miss, Never Replay"

To guarantee you **never miss processing a message**, you must hold back the Kafka offset commit until processing finishes. Because a pod or JVM can crash in the microsecond *after* your business logic runs and *before* the offset commit reaches Kafka, Kafka will intentionally redeliver that last uncommitted record on startup.

How you guarantee that redelivered message is **never double-processed** depends on what your Camel route writes to.

### Do Messages Have to Be Transactional?

**No.**
- **Upstream messages do not need Kafka transactions:** Standard Kafka records produced with default `acks=all` + `enable.idempotence=true` work completely fine.
- **Your Camel route does not need Kafka transactions** unless you are doing pure **Kafka → Camel → Kafka** streaming and want broker-managed EOS without tracking message IDs.

---

### Pattern 1: Database Sink with Unique Constraint / Upsert (Simplest — Zero Transactions Needed)

If your route writes to a database table with a `UNIQUE` constraint on a deterministic business ID (e.g., `order_id` or `event_id`), a single atomic `UPSERT` / `INSERT ... ON CONFLICT DO NOTHING` prevents duplicates without needing Kafka transactions or a separate idempotency table.

#### `application.yml`
```yaml
camel:
  component:
    kafka:
      brokers: localhost:9092
      auto-commit-enable: false
      allow-manual-commit: true
      break-on-first-error: true
      additional-properties:
        # Enable broker-driven incremental rebalancing on Kafka 4.x+
        "[group.protocol]": consumer
```

#### Camel Route
```java
@Component
public class OrderIngestRoute extends RouteBuilder {

    @Override
    public void configure() {
        from("kafka:orders-in?groupId=order-service")
            .routeId("orders-upsert-route")
            // Executes atomic INSERT ... ON CONFLICT DO NOTHING
            .bean(OrderRepository.class, "upsertOrder")
            // Commit Kafka offset only after DB write succeeds
            .process(exchange -> {
                KafkaManualCommit manual = exchange.getIn()
                    .getHeader(KafkaConstants.MANUAL_COMMIT, KafkaManualCommit.class);
                if (manual != null) {
                    manual.commit();
                }
            });
    }
}
```

---

### Pattern 2: Arbitrary Database Logic (`JdbcMessageIdRepository` + Local SQL Transaction)

If your DB logic performs non-idempotent updates (e.g., incrementing balances or inserting across multiple tables without a natural unique constraint), pair Camel's **`idempotentConsumer` EIP** with **`JdbcMessageIdRepository`** sharing the **same Spring `PlatformTransactionManager`**.

- Your business SQL changes and the `CAMEL_MESSAGEPROCESSED` record commit **atomically in one SQL transaction**.
- If the pod crashes right before `manual.commit()`, Kafka replays the record → Camel sees the ID already committed in `JdbcMessageIdRepository` → skips business logic (`skipDuplicate=true`) → commits the Kafka offset cleanly.

```java
@Configuration
public class KafkaIdempotencyConfig {

    @Bean
    public JdbcMessageIdRepository jdbcIdempotentRepo(
            DataSource dataSource, TransactionTemplate transactionTemplate) {
        return new JdbcMessageIdRepository(dataSource, transactionTemplate, "order-service");
    }
}
```

```java
@Component
public class TransactionalDbKafkaRoute extends RouteBuilder {

    private final JdbcMessageIdRepository jdbcIdempotentRepo;

    public TransactionalDbKafkaRoute(JdbcMessageIdRepository jdbcIdempotentRepo) {
        this.jdbcIdempotentRepo = jdbcIdempotentRepo;
    }

    @Override
    public void configure() {
        from("kafka:orders-in?groupId=order-service"
                + "&autoCommitEnable=false"
                + "&allowManualCommit=true"
                + "&breakOnFirstError=true")
            .routeId("orders-transactional-db-route")
            .idempotentConsumer(
                    simple("${header[kafka.TOPIC]}-${header[kafka.PARTITION]}-${header[kafka.OFFSET]}"),
                    jdbcIdempotentRepo)
                .skipDuplicate(true)
                // Local Spring SQL transaction (NOT a Kafka transaction)
                .transacted()
                .bean(OrderService.class, "processOrder")
            .end()
            // Runs for both newly processed messages and skipped duplicates
            .process(exchange -> {
                KafkaManualCommit manual = exchange.getIn()
                    .getHeader(KafkaConstants.MANUAL_COMMIT, KafkaManualCommit.class);
                if (manual != null) {
                    manual.commit();
                }
            });
    }
}
```

---

### Pattern 3: Calling External REST APIs (No DB in Service)

HTTP calls cannot participate in database or Kafka transactions:
1. Pass a deterministic **`Idempotency-Key`** header to the downstream API if it supports one.
2. Wrap the call in `.idempotentConsumer(..., sharedRepo).eager(false)` (using Redis, JDBC, or Camel's `KafkaIdempotentRepository` backed by a compacted Kafka topic). Setting `eager(false)` ensures the message ID is only marked processed *after* the downstream call succeeds, preventing a mid-flight `kill -9` crash from dropping a message.
3. Commit the Kafka offset via `KafkaManualCommit` at the end of the route.

---

### Pattern 4: Pure Kafka → Camel → Kafka Native EOS (Apache Camel 4.24+)

If your route reads from Kafka, transforms/enriches in memory, and publishes to another Kafka topic, **Apache Camel 4.24+** supports native Kafka read-process-write transactions (`exactlyOnce=true`), committing source consumer offsets and output records atomically via `sendOffsetsToTransaction`:

```java
from("kafka:orders-in?groupId=order-enricher"
        + "&exactlyOnce=true"
        + "&autoCommitEnable=false"
        + "&allowManualCommit=true"
        + "&breakOnFirstError=true"
        + "&consumersCount=1")
    .routeId("orders-kafka-eos-route")
    .bean(OrderEnricher.class, "enrich")
    .to("kafka:orders-enriched?exactlyOnce=true"
        + "&additionalProperties[transactional.id]=orders-enricher-tx");
```
*(Downstream consumers reading `orders-enriched` must configure `isolationLevel=read_committed`.)*

---

## Production Checklist for `camel-kafka`

1. **Always set `breakOnFirstError=true` when using manual commits:** Camel defaults `breakOnFirstError` to `false`. Without `true`, if record #3 in a polled batch of 50 fails, Camel logs the exception and processes record #4—whose manual commit implicitly acknowledges record #3 in Kafka, silently losing it.
2. **Handle poison pills with a Dead Letter Topic (DLT):** Because `breakOnFirstError=true` halts and re-polls on unhandled exceptions, a malformed message will block its partition indefinitely unless `onException(...)` or `deadLetterChannel("kafka:orders-in.DLT")` routes unrecoverable records to a DLT and commits the offset.
3. **Keep retry time below `max.poll.interval.ms`:** If synchronous retries exceed `max.poll.interval.ms` (default 5 minutes), the broker evicts your consumer and triggers a partition rebalance before your manual commit executes.
