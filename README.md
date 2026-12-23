# Cursus

**A transactional outbox for Quarkus.** Write an event in the same database transaction as your
business data; Cursus publishes it to Kafka or RabbitMQ afterwards — reliably, in order per
aggregate, from as many application instances as you run.

- **Atomic by construction:** the event is a row in your database, committed or rolled back
  together with your change. No dual writes, no lost or phantom events.
- **At-least-once delivery** with retries, exponential backoff and a `DEAD` state that you can
  monitor and requeue.
- **Per-aggregate ordering** across instances, topics and retries.
- **Multi-instance safe:** claims lock rows (`SELECT … FOR UPDATE SKIP LOCKED` on JDBC,
  transactions on MongoDB) and take leases, so a crashed instance's work is picked up by the others.
- **Storage:** PostgreSQL, MySQL, MariaDB (JDBC) or MongoDB (replica set). **Broker:** Apache
  Kafka, RabbitMQ, or your own publisher.
- **Quarkus-native:** proper extensions with build-time validation, Micrometer metrics,
  OpenTelemetry tracing, a readiness health check, a Dev UI card, and native-image support.

> Cursus is named after the *cursus publicus*, the courier service of the Roman Empire.

## Contents

1. [Requirements](#requirements)
2. [Getting started](#getting-started)
3. [MongoDB](#mongodb)
4. [RabbitMQ](#rabbitmq)
5. [How it works](#how-it-works)
6. [Delivery guarantees](#delivery-guarantees)
7. [Configuration](#configuration)
8. [Database schema](#database-schema)
9. [Monitoring and operations](#monitoring-and-operations)
10. [Extending Cursus](#extending-cursus)
11. [Compatibility and versioning](#compatibility-and-versioning)
12. [Building from source](#building-from-source)
13. [License](#license)

## Requirements

- Java 17 or newer
- Quarkus 3.38 or newer (0.5.0 is built against 3.38.3)
- One storage: PostgreSQL, MySQL 8.0.13+, MariaDB 10.6+, or a MongoDB 5.0+ replica set (not sharded)
- One broker: Apache Kafka or RabbitMQ, unless you plug in your own publisher

Tested with PostgreSQL 16, MySQL 8.4, MariaDB 11.4, MongoDB 7.0, Kafka 3.8/3.9 and RabbitMQ 4.1.

| Module | Use it for |
|---|---|
| `cursus-jdbc` | Storage in a PostgreSQL / MySQL / MariaDB table, in your JTA transaction |
| `cursus-mongodb` | Storage in a MongoDB collection, in your `ClientSession` transaction |
| `cursus-kafka` | Publishing to Apache Kafka |
| `cursus-rabbitmq` | Publishing to RabbitMQ, with publisher confirms |
| `cursus-core` | The shared core; pulled in by the modules above |

An application uses one storage module and one publisher module.

## Getting started

This example uses PostgreSQL with Hibernate ORM (Panache) and Kafka. A complete, runnable version —
with a consumer — is [`examples/quickstart`](examples/quickstart): `mvn quarkus:dev` and one `curl`.

### 1. Add the dependencies

> **Not on Maven Central yet.** Until 0.5.0 is released, build it from source
> (`mvn install`, see [Building from source](#building-from-source)) and use
> `0.5.0-SNAPSHOT`.

```xml
<dependency>
    <groupId>io.github.damiangrudzien</groupId>
    <artifactId>cursus-jdbc</artifactId>
    <version>0.5.0</version>
</dependency>
<dependency>
    <groupId>io.github.damiangrudzien</groupId>
    <artifactId>cursus-kafka</artifactId>
    <version>0.5.0</version>
</dependency>
```

Or import the BOM once and leave the versions out of every `cursus-*` dependency:

```xml
<dependencyManagement>
    <dependencies>
        <dependency>
            <groupId>io.github.damiangrudzien</groupId>
            <artifactId>cursus-bom</artifactId>
            <version>0.5.0</version>
            <type>pom</type>
            <scope>import</scope>
        </dependency>
    </dependencies>
</dependencyManagement>
```

Declare them **after** your other HTTP-capable extensions (`quarkus-rest`, `quarkus-smallrye-health`,
`quarkus-micrometer-registry-prometheus`, …). Declared before them, the whole Dev UI
(`/q/dev-ui`) answers 404 in `quarkus dev` — every extension's card, not only this one. This is a
Quarkus dependency-ordering quirk and affects dev mode only.

### 2. Publish an event in your business transaction

```java
import io.github.damiangrudzien.cursus.core.model.OutboxEvent;
import io.github.damiangrudzien.cursus.core.service.OutboxService;

@ApplicationScoped
public class OrderService {

    @Inject
    OutboxService outbox;

    @Transactional
    public void createOrder(ShopOrder order) {
        order.persist();

        outbox.publish(OutboxEvent.builder()
                .eventType("OrderCreated")
                .aggregateType("Order")
                .aggregateId(order.id.toString())
                .payload(toJson(order))
                .headers(Map.of("correlation-id", correlationId))
                .build());
    }
}
```

`publish()` requires an active transaction (`@Transactional(MANDATORY)`): it throws instead of
silently opening its own, which would break the atomicity the pattern exists for. If the
transaction rolls back, the event is never sent. Hibernate ORM, Panache, plain JDBC or jOOQ on the
same datasource all share that transaction — anything that writes through Agroal under JTA.
Reactive data access (Hibernate Reactive, reactive SQL clients) doesn't take part in JTA, so it
can't share it yet.

### 3. Configure

```properties
quarkus.datasource.db-kind=postgresql
# production only: in dev mode and tests, Dev Services start Kafka when this is unset
%prod.kafka.bootstrap.servers=broker:9092

# let in-flight requests finish before Hibernate ORM shuts down (see below)
quarkus.shutdown.timeout=PT30S
```

That's all: the outbox table is created at startup (in production you'll usually let Flyway or
Liquibase own it instead, see [Database schema](#database-schema)), and every event is published
to the topic named after its event type (`OrderCreated` here) with the `aggregateId` as the record
key. In dev mode and tests, Quarkus Dev Services provide the database and Kafka.

**A named datasource:** set `quarkus.cursus.jdbc.datasource=orders` to keep the outbox in
`quarkus.datasource."orders"` — the datasource of the business data, since one transaction can't
span two (non-XA) datasources.

**MySQL / MariaDB:** also set `quarkus.datasource.jdbc.transaction-isolation-level=read-committed`
(`quarkus.datasource."<name>".jdbc.transaction-isolation-level` for a named datasource).
At InnoDB's default `REPEATABLE READ`, the outbox claims' locking reads take gap locks that
deadlock with your transactions' outbox inserts, so some business transactions fail with
"Deadlock found". Cursus logs a warning at startup when the datasource runs at that level.

### 4. Shut down cleanly

A transaction that commits **after** Hibernate ORM has shut down loses its entity changes —
Hibernate skips the flush once its `SessionFactory` is closed — while SQL already executed on its
connection, such as the outbox `INSERT`, still commits. The result is an event for a change that
never happened. Quarkus waits for running HTTP requests before shutting extensions down only when
`quarkus.shutdown.timeout` is set (by default it doesn't wait), so set it. Work running on threads
you manage yourself (executors, consumers) must be stopped and awaited in an
`@Observes ShutdownEvent` method, which runs before Hibernate ORM is closed.

## MongoDB

MongoDB doesn't take part in JTA transactions, so `OutboxService` can't give it the atomicity
guarantee — with `quarkus.cursus.repository.type=mongodb`, injecting `OutboxService` fails the
build. Use `MongoOutboxService` inside your own MongoDB transaction instead:

```xml
<dependency>
    <groupId>io.github.damiangrudzien</groupId>
    <artifactId>cursus-mongodb</artifactId>
    <version>0.5.0</version>
</dependency>
```

```properties
quarkus.cursus.repository.type=mongodb
quarkus.mongodb.connection-string=mongodb://localhost:27017/?replicaSet=rs0
quarkus.mongodb.database=shop
```

```java
@Inject MongoClient mongoClient;
@Inject MongoOutboxService outbox;

public void createOrder(ShopOrder order) {
    try (ClientSession session = mongoClient.startSession()) {
        session.withTransaction(() -> {
            orders.insertOne(session, toDocument(order));

            outbox.publish(OutboxEvent.builder()
                    .eventType("OrderCreated")
                    .aggregateType("Order")
                    .aggregateId(order.id())
                    .payload(toJson(order))
                    .build(), session);
            return null;
        });
    }
}
```

The guarantee holds when your business write goes to the same MongoDB deployment in the same
session, and `publish` refuses a session without an active transaction. With a named client
(`quarkus.cursus.mongodb.client=orders`), the outbox lives in that client's database, and the
session must be one of that client's. Use `withTransaction`: two
transactions publishing for the same aggregate conflict by design (each aggregate has a sequence
counter, a small document in `<collection>_counters`), and `withTransaction` retries the second one
once the first has committed — which is what keeps the aggregate's events in commit order. With
`startTransaction()`/`commitTransaction()`, retry a `TransientTransactionError` yourself.

The outbox lives in the client's `quarkus.mongodb[."name"].database`, or in a database named
`outbox` without one — a database in the connection string is not used. `<collection>_counters`
keeps one small document per aggregate, also after its events were cleaned up; delete a counter
only for an aggregate that has no outbox events left.

With `quarkus.cursus.mongodb.auto-create-collection=false`, create the collection, its
`<collection>_counters` companion and these indexes yourself before the first publish:

```javascript
db.outbox_events.createIndex({ status: 1, createdAt: 1, _id: 1, aggregateId: 1 }) // claims
db.outbox_events.createIndex({ aggregateId: 1, status: 1, seq: 1 })
db.outbox_events.createIndex({ status: 1, nextRetryAt: 1 })
db.outbox_events.createIndex({ status: 1, publishedAt: 1 })
db.createCollection("outbox_events_counters")
```

A **replica set** is required (a single-node one is fine): standalone `mongod` has no
multi-document transactions. Everything else — ordering, retries, leases, chains, cleanup,
metrics, administration and the Dev UI card — works the same as with JDBC, with two differences:
an outcome recorded after its lease expired is dropped (JDBC also records it when nobody holds
the event), and aggregates are served by their oldest PENDING `createdAt` rather than their head's
— they differ only when `createdAt` doesn't follow publish order.

## RabbitMQ

Swap `cursus-kafka` for `cursus-rabbitmq` and select it (the publisher, like the storage, is a
build-time choice):

```xml
<dependency>
    <groupId>io.github.damiangrudzien</groupId>
    <artifactId>cursus-rabbitmq</artifactId>
    <version>0.5.0</version>
</dependency>
```

```properties
quarkus.cursus.publisher.type=rabbitmq
quarkus.cursus.rabbitmq.uri=amqp://user:password@broker:5672/%2F
```

Every event becomes one persistent message on the exchange `quarkus.cursus.rabbitmq.exchange`
(default `outbox`, a durable topic exchange the publisher declares), with the event type as the
routing key, and counts as published only once the broker has **confirmed** it. Messages are
published `mandatory`: an event no queue is bound for fails its attempt (retried, then `DEAD`)
instead of being dropped by the broker — so bind your queues before you publish. The message id
is the event id; the headers are the same as on Kafka, plus `outbox-aggregate-id` (AMQP has no
record key).

**Ordering on RabbitMQ:** the events of one aggregate leave Cursus in order, one confirmed before
the next, so they enter a queue in order. They reach your consumer in order only if all of an
aggregate's events are routed to the **same queue** and that queue has **one active consumer**
at a time (e.g. `x-single-active-consumer`, or a consistent-hash exchange in front of several such
queues). Competing consumers on one queue, or an aggregate's event types bound to different
queues, give up per-aggregate order.

## How it works

```
 your transaction                       Cursus processor (every instance)
 ┌───────────────────────────────┐      ┌────────────────────────────────────────┐
 │ INSERT INTO orders …          │      │ 1. claim a batch of PENDING events     │
 │ INSERT INTO outbox_events …   │ ───▶ │    (FOR UPDATE SKIP LOCKED + lease)    │
 │ COMMIT                        │      │ 2. publish to the broker, no tx open   │
 └───────────────────────────────┘      │ 3. mark PUBLISHED / FAILED / DEAD      │
                                        └────────────────────────────────────────┘
```

A scheduled job polls the table (`quarkus.cursus.polling.interval`, default 5 s). While there is a
backlog it runs cycles back to back instead of waiting for the next tick, for up to
`quarkus.cursus.polling.drain-max-duration`. Different aggregates are published in parallel; the
events of one aggregate are published one after another.

### Event lifecycle

```
PENDING ──claim──▶ PROCESSING ──ack──▶ PUBLISHED ──cleanup──▶ (deleted)
                       │
                       └─error─▶ FAILED ──retry──▶ PROCESSING
                                   │
                                   └─max attempts─▶ DEAD ──requeue──▶ PENDING

PROCESSING whose lease expired (instance crashed) ──▶ PENDING
```

| Status | Meaning |
|---|---|
| `PENDING` | Waiting to be published |
| `PROCESSING` | Claimed by an instance (leased) |
| `PUBLISHED` | Acknowledged by the broker; deleted after the retention period |
| `FAILED` | An attempt failed; retried after a backoff |
| `DEAD` | Out of attempts — needs an operator, see [DEAD events](#dead-events) |

## Delivery guarantees

### At-least-once

An event is published **at least once**. If an instance crashes after the broker acknowledged a
message but before the event was marked `PUBLISHED`, its lease expires and the event is sent again.
**Consumers must be idempotent**, and a redelivery can arrive after later events of the same
aggregate (see [Ordering](#ordering)). Exactly-once would require Kafka transactions on the producer
and `read_committed` on every consumer; Cursus deliberately doesn't do that.

A recovered lease doesn't count as a failed attempt, so an event that crashes the instance
publishing it (a payload too large for its memory, say) is retried without end instead of going
`DEAD` — a steadily rising `cursus.events.recovered` is the sign.

Every record carries these headers, plus the headers of the `OutboxEvent` — except the control
headers starting with `_outbox_` (read by Cursus, never sent) and any event header named like one
of these or `outbox-aggregate-id` (sent on RabbitMQ), which always carry Cursus's own values, so an event header copied from an incoming
request can't fake an event id:

| Header | Value |
|---|---|
| `outbox-event-id` | The event's UUID — use it as the deduplication key |
| `outbox-event-type` | e.g. `OrderCreated` |
| `outbox-aggregate-type` | e.g. `Order` |

The robust consumer pattern is a deduplication table claimed atomically in the consumer's own
transaction:

```sql
CREATE TABLE processed_events (
    event_id     VARCHAR(36) PRIMARY KEY,
    processed_at TIMESTAMPTZ NOT NULL
);
```

```java
// INSERT … ON CONFLICT DO NOTHING (MySQL: INSERT IGNORE) - the insert itself is the check, so two
// concurrent redeliveries can't both pass it
int claimed = em.createNativeQuery("""
        INSERT INTO processed_events (event_id, processed_at) VALUES (?1, now())
        ON CONFLICT (event_id) DO NOTHING""")
        .setParameter(1, eventId)
        .executeUpdate();
if (claimed == 0) {
    return; // already processed
}
// … handle the event in the same transaction
```

Naturally idempotent handlers (upserts, "set status to X") need no table.

### Ordering

The events of one `aggregateId` are delivered in order — across instances, topics and retries —
as long as the transactions publishing them for that aggregate don't run concurrently. A `FAILED`
event holds back the later events of its aggregate until it is published; with
`quarkus.cursus.ordering.dead-blocks-aggregate=true` (the default) a `DEAD` one does too, until it
is requeued.

- The order is a database-assigned sequence, never your clock.
- **JDBC:** the sequence is assigned when the row is inserted, not when it commits. Two concurrent
  transactions publishing for the same aggregate can commit in the opposite order of their
  numbers; the event committed first is then claimed and delivered first, whatever order you
  meant. Serialize the writes of an aggregate — e.g. lock its row (`PESSIMISTIC_WRITE`) in the
  transaction that publishes the event — and the delivery order is your order.
- **MongoDB:** serialized by construction: the aggregate's sequence counter is written in the
  publishing transaction, so a second concurrent one conflicts and is retried after the first has
  committed (see [MongoDB](#mongodb)).
- One claim takes up to `quarkus.cursus.ordering.max-events-per-aggregate` (default 20) consecutive
  events of an aggregate and sends them strictly in sequence — each only after the previous one was
  acknowledged.
- The *first* delivery of each event is in order; a *redelivery* (see above) can arrive after
  later events. Consumers should ignore versions older than the one they've already applied.
- A retry waits for `quarkus.cursus.retry.base-delay` (default 1 minute, doubling per attempt up
  to `quarkus.cursus.retry.max-delay`, 15 minutes), and the events behind it wait too. Lower it if
  latency matters more than sparing a struggling broker.
- When the broker is down, every event claimed meanwhile fails attempt after attempt. With the
  defaults its 10 attempts span about an hour and a half before it goes `DEAD`; size
  `max-attempts` and `max-delay` for the longest outage you want to ride out without requeuing.

### Polling, not log tailing

Cursus polls the outbox table. Change data capture (e.g. Debezium's outbox router) tails the
database log instead: lower latency and no polling load, but it needs Kafka Connect and log access,
and it is at-least-once as well. Cursus is the simpler option when a few seconds of latency are
fine and you'd rather not run extra infrastructure.

## Configuration

All options live under `quarkus.cursus.*`. Durations accept `PT30S` / `P7D` or `30s` / `7d`; a bare
number means seconds. The values are validated at build time and again at startup, so an invalid
environment variable stops the application instead of breaking the job later.

| Property | Default | Description |
|---|---|---|
| `quarkus.cursus.repository.type` | `jdbc` | Storage module to use (`jdbc`, `mongodb`); fixed at build time |
| `quarkus.cursus.publisher.type` | `kafka` | Publisher module to use (`kafka`, `rabbitmq`); fixed at build time |
| `quarkus.cursus.enabled` | `true` | Run the scheduled jobs on this instance (polling, cleanup, backlog gauges); `publish()` works either way |
| `quarkus.cursus.polling.interval` | `PT5S` | Polling interval when idle |
| `quarkus.cursus.polling.batch-size` | `100` | Max events per cycle (at most 10000) |
| `quarkus.cursus.polling.drain-max-duration` | `PT5S` | How long one run may keep starting cycles back to back while there's work; `PT0S` = one cycle per interval |
| `quarkus.cursus.ordering.max-events-per-aggregate` | `20` | Max consecutive events of one aggregate per claim, sent in sequence |
| `quarkus.cursus.ordering.dead-blocks-aggregate` | `true` | Whether a `DEAD` event keeps blocking later events of its aggregate |
| `quarkus.cursus.retry.enabled` | `true` | Retry failed events; `false` sends a failure straight to `DEAD` |
| `quarkus.cursus.retry.max-attempts` | `10` | Attempts before `DEAD`; lowered, it also applies to events already `FAILED` |
| `quarkus.cursus.retry.base-delay` | `PT1M` | Backoff: next attempt after `min(base-delay × 2^(failures - 1), max-delay)` |
| `quarkus.cursus.retry.max-delay` | `PT15M` | Longest wait between two attempts (at least `base-delay`) |
| `quarkus.cursus.publish.timeout` | `PT10S` | Publish budget of one cycle; must be shorter than the lease |
| `quarkus.cursus.cleanup.enabled` | `true` | Delete old `PUBLISHED` events |
| `quarkus.cursus.cleanup.retention` | `P7D` | How long `PUBLISHED` events are kept |
| `quarkus.cursus.cleanup.dead-enabled` | `false` | Also delete old `DEAD` events (never delivered — enable only if you capture them elsewhere) |
| `quarkus.cursus.cleanup.dead-retention` | `P30D` | How long `DEAD` events are kept when `dead-enabled=true` |
| `quarkus.cursus.cleanup.batch-size` | `1000` | Rows per cleanup `DELETE` |
| `quarkus.cursus.cleanup.cron` | `0 0 0 * * ?` | When the cleanup job runs |
| `quarkus.cursus.metrics.stats-interval` | `PT30S` | Refresh interval of the backlog gauges (and of the health check's numbers) |
| `quarkus.cursus.tracing.enabled` | `true` | Carry trace context and create send spans (with `quarkus-opentelemetry`); fixed at build time |
| `quarkus.cursus.health.enabled` | `true` | Register the readiness check (with `quarkus-smallrye-health`); fixed at build time |
| `quarkus.cursus.health.max-oldest-pending-age` | — | Readiness DOWN while the oldest `PENDING` event is older than this |
| `quarkus.cursus.health.max-dead` | — | Readiness DOWN while there are more `DEAD` events than this |
| `quarkus.cursus.jdbc.datasource` | default datasource | Named datasource holding the outbox table — the one your business writes use; fixed at build time |
| `quarkus.cursus.jdbc.auto-create-table` | `true` | Create the table at startup; set `false` with Flyway/Liquibase |
| `quarkus.cursus.jdbc.lease-duration` | `PT30S` | Lease of a claimed event before another instance may reclaim it; timed on each instance's clock, so keep the clocks in sync (NTP) |
| `quarkus.cursus.mongodb.client` | default client | Named MongoDB client holding the outbox (in that client's `database`); fixed at build time |
| `quarkus.cursus.mongodb.collection-name` | `outbox_events` | Collection for outbox events |
| `quarkus.cursus.mongodb.auto-create-collection` | `true` | Create the collection, its `_counters` collection and the indexes at startup |
| `quarkus.cursus.mongodb.lease-duration` | `PT30S` | As `jdbc.lease-duration`, for MongoDB |
| `quarkus.cursus.kafka.producer.bootstrap-servers` | `${kafka.bootstrap.servers:localhost:9092}` | Kafka bootstrap servers (Dev Services work out of the box) |
| `quarkus.cursus.kafka.producer.acks` | `all` | Producer `acks`; anything but `all` needs `enable-idempotence=false` |
| `quarkus.cursus.kafka.producer.enable-idempotence` | `true` | Idempotent producer (keeps retries in order) |
| `quarkus.cursus.kafka.producer.linger` | `PT0.005S` | Producer `linger.ms` |
| `quarkus.cursus.kafka.producer.retries` | Kafka's default | Producer `retries`; `0` needs `enable-idempotence=false` |
| `quarkus.cursus.kafka.producer.client-id` | unset | Producer `client.id` |
| `quarkus.cursus.kafka.producer.close-timeout` | `PT30S` | How long shutdown waits for buffered records |
| `quarkus.cursus.kafka.producer.properties.*` | — | Any other producer property, e.g. `…properties.security.protocol=SASL_SSL`; `max.block.ms` is always `quarkus.cursus.publish.timeout` |
| `quarkus.cursus.kafka.topic-prefix` | — | Prefix prepended to the event type to form the topic |
| `quarkus.cursus.kafka.use-aggregate-type-as-topic-prefix` | `false` | Topic = `{aggregateType}.{eventType}` |
| `quarkus.cursus.kafka.allow-topic-override-header` | `false` | Let an event's `_outbox_topic` header choose its topic — only if event headers never come from untrusted input |
| `quarkus.cursus.rabbitmq.uri` | `amqp://guest:guest@localhost:5672/%2F` | The broker; `amqps://…` for TLS (verified against the JVM trust store) |
| `quarkus.cursus.rabbitmq.connection-name` | `cursus-outbox` | Connection name shown in the management UI |
| `quarkus.cursus.rabbitmq.exchange` | `outbox` | Exchange every event is published to |
| `quarkus.cursus.rabbitmq.declare-exchange` | `true` | Declare the exchange (durable) when the channel opens; `false` if the topology is managed elsewhere |
| `quarkus.cursus.rabbitmq.exchange-type` | `topic` | Type of the declared exchange: `topic`, `direct`, `fanout` or `headers` |
| `quarkus.cursus.rabbitmq.routing-key-prefix` | — | Prefix prepended to the event type to form the routing key |
| `quarkus.cursus.rabbitmq.use-aggregate-type-as-routing-key-prefix` | `false` | Routing key = `{aggregateType}.{eventType}` |
| `quarkus.cursus.rabbitmq.allow-routing-key-override-header` | `false` | Let an event's `_outbox_routing_key` header choose its routing key — only if event headers never come from untrusted input |
| `quarkus.cursus.rabbitmq.mandatory` | `true` | Fail the attempt when no queue is bound for the message |
| `quarkus.cursus.rabbitmq.content-type` | `application/json` | `content-type` of every message |
| `quarkus.cursus.rabbitmq.close-timeout` | `PT10S` | How long shutdown waits for outstanding confirms |

**Topic selection**, first match wins: the `_outbox_topic` header (only with
`allow-topic-override-header=true`), then `{aggregateType}.{eventType}` (with
`use-aggregate-type-as-topic-prefix=true`), then `{topic-prefix}{eventType}`. The record key is
always the `aggregateId`, which keeps an aggregate's events in one partition. RabbitMQ's
**routing key** is resolved the same way (`_outbox_routing_key`, `use-aggregate-type-as-routing-key-prefix`,
`routing-key-prefix`).

## Database schema

By default the JDBC module creates its table at startup. For production you'll usually manage it
with your migration tool — set `quarkus.cursus.jdbc.auto-create-table=false` and use one of the
scripts in the `cursus-jdbc` jar:

**Flyway**

```properties
quarkus.flyway.migrate-at-start=true
# MySQL / MariaDB: classpath:db/flyway/mysql
quarkus.flyway.locations=classpath:db/flyway/postgresql
quarkus.cursus.jdbc.auto-create-table=false
```

If your own migrations share the Flyway history with higher version numbers (e.g. `V100__…`), set
`quarkus.flyway.out-of-order=true`, so a later Cursus migration (`V2__…`) can still be applied.

**Liquibase** (the dialect is detected automatically; it runs the same SQL as Flyway)

```properties
quarkus.liquibase.migrate-at-start=true
quarkus.liquibase.change-log=db/liquibase/outbox-changelog-master.xml
quarkus.cursus.jdbc.auto-create-table=false
```

**Plain SQL**, for a schema owned by a DBA: `db/flyway/postgresql/V1__create_outbox_events.sql` or
`db/flyway/mysql/V1__create_outbox_events.sql`.

**Auto-create or migrations.** Auto-create (the default) runs the same `V1` script as Flyway and
Liquibase when the table is missing, and creates any of the script's indexes that are missing; it
never alters an existing table or index: a later release that changes the
schema ships the change as a new migration script (`V2__…`) only. So for production, manage the
table with Flyway or Liquibase from the start. To switch a table auto-create made: on PostgreSQL
`V1` runs over it unchanged (every statement is `IF NOT EXISTS`); on MySQL/MariaDB drop its five
`idx_outbox_*` indexes first — `V1` creates them again, and MySQL has no `CREATE INDEX IF NOT
EXISTS`.

**Column limits:** `id` holds up to 36 characters (a UUID, the default when you don't set one);
`eventType`, `aggregateType` and `aggregateId` up to 255; on MySQL/MariaDB the payload up to 16 MB
and the headers (as JSON) up to 64 KB. A longer value fails the insert, and with it your
transaction.

## Monitoring and operations

### Metrics

With a Micrometer registry on the classpath, Cursus exports the metrics below. The names follow
Micrometer's conventions, so each registry renders them its own way — Prometheus, for example, as
`cursus_events_dead_total{event_type="…",aggregate_type="…"}`.

| Metric | Type | |
|---|---|---|
| `cursus.events.published` / `.failed` / `.dead` | counter | tagged `event.type`, `aggregate.type` |
| `cursus.events.recovered` / `.released` | counter | leases reclaimed after a crash / released on shutdown |
| `cursus.publish.latency` | timer | event creation → acknowledged publish, tagged like the counters |
| `cursus.backlog.pending` / `.failed` / `.dead` | gauge | current counts |
| `cursus.backlog.oldest.pending.age` | gauge, seconds | age of the oldest `PENDING` event |
| `cursus.backlog.blocked.aggregates` / `.blocked.pending` | gauge | aggregates (and their events) held back behind a `FAILED`/`DEAD` event |
| `cursus.polling.cycle.duration`, `cursus.claim.size`, `cursus.polling.drain.iterations`, `cursus.events.chain.released` | timer / summary / counter | processor internals |

```promql
increase(cursus_events_dead_total[5m]) > 0                     # new DEAD events
cursus_backlog_oldest_pending_age_seconds > 300                # the outbox is falling behind
sum by (event_type) (rate(cursus_events_failed_total[5m]))    # failing attempts per event type
```

The `event.type` / `aggregate.type` tags come from your events — keep them low-cardinality: a
fixed set of names like `OrderCreated`, never anything per event (an id or a timestamp in
`eventType`), since every distinct value becomes its own time series.

### DEAD events

When an event runs out of attempts, Cursus reports it three ways:

1. an `ERROR` log line with MDC fields `outbox.eventId`, `outbox.eventType`,
   `outbox.aggregateType`, `outbox.aggregateId`, `outbox.retryCount`, `outbox.lastError`;
2. the `cursus.events.dead` counter;
3. an asynchronous CDI event you can observe:

```java
void onDead(@ObservesAsync OutboxDeadEvent dead) {
    OutboxEvent event = dead.getOutboxEvent();
    alerts.send("DEAD outbox event " + event.getId() + ": " + event.getLastError());
}
```

Once the cause is fixed, requeue it with `OutboxAdministration` (implemented by both storage
modules; there is no built-in HTTP endpoint — wire it into your own admin API, behind your
authorization):

```java
@Inject OutboxAdministration admin;

long dead = admin.countByStatus(OutboxEventStatus.DEAD);
List<OutboxEvent> page = admin.findByStatus(OutboxEventStatus.DEAD, 0, 50); // oldest first, read-only
boolean requeued = admin.requeueDeadEvent(eventId); // back to PENDING with fresh attempts
```

With `dead-blocks-aggregate=true`, a requeued event is still delivered before the later events of
its aggregate, which waited behind it.

### Tracing

With `quarkus-opentelemetry` in the application, a trace runs from the request that published an
event through the broker to its consumers:

1. `publish()` stores the current trace context in the event's headers (`traceparent`,
   `tracestate`, and `baggage` — whatever your configured propagators write), unless you already
   set one yourself;
2. each send attempt is a `PRODUCER` span `send <eventType>`, a child of that stored context, with
   the messaging attributes (`messaging.system`, `messaging.message.id`) and Cursus's own
   (`cursus.event.type`, `cursus.aggregate.type`, `cursus.aggregate.id`, `cursus.attempt`); a
   failed attempt ends it as an error;
3. the message carries that span's context, so an instrumented consumer continues the trace.

`quarkus.cursus.tracing.enabled=false` (build time) turns it off.

### Health

With `quarkus-smallrye-health` in the application, readiness (`/q/health/ready`) carries a
**Cursus outbox** check with the backlog of the last stats refresh (`pending`, `failed`, `dead`,
`oldestPendingAgeSeconds`, …). It is UP unless you set a threshold:

```properties
# DOWN while the oldest PENDING event is older than 10 minutes
quarkus.cursus.health.max-oldest-pending-age=PT10M
# DOWN while there is any DEAD event
quarkus.cursus.health.max-dead=0
```

A broker outage alone never turns it DOWN: the application should keep accepting writes then —
that's what the outbox is for — and a DOWN readiness takes the instance out of the load balancer.
Set `max-oldest-pending-age` well above the outages you want to ride out. The numbers come from
the last stats refresh (`measuredAt` in the data); while the storage can't be read, the check keeps
reporting the last snapshot — the storage's own health check (e.g. the datasource's) covers that.
`quarkus.cursus.health.enabled=false` (build time) leaves the check out.

### Dev UI

In `quarkus dev`, the **Cursus - Core** card in the Dev UI shows the backlog, the `FAILED` events,
and the `DEAD` events with a **Requeue** button. None of it is part of a production build.

## Extending Cursus

Replace a built-in implementation with a CDI bean annotated `@Alternative @Priority(1)`.

**Your own broker:**

```java
@ApplicationScoped
@Alternative
@Priority(1)
public class SqsOutboxPublisher implements OutboxEventPublisher {

    @Override
    public void publish(OutboxEvent event) {
        // send it; throw to count the attempt as failed
    }
}
```

`publish` is called with no transaction open. On its own it sends one event at a time, and
`quarkus.cursus.publish.timeout` can't interrupt a call that hangs — bound it with your client's
timeouts, well below the lease duration. Override `publishAsync` as well to have the events of
different aggregates in flight at the same time.

**Your own storage:** implement `OutboxRepository` (and optionally `StaleLockRecoverable`,
`StaleLockRelease`, `OutboxStatsProvider`, `OutboxAdministration`). The Javadoc of each interface
describes the contract — above all, that two events of one aggregate may never be claimed at the
same time. Remove the built-in storage module from the classpath: left there, its repository still
serves whichever of the optional interfaces yours doesn't implement.

**Encrypting payloads at rest:** the table holds every payload for the retention period. Register
an `OutboxPayloadTransformer` to change what is stored:

```java
@ApplicationScoped
public class EncryptingPayloadTransformer implements OutboxPayloadTransformer {

    @Inject Cipher cipher;

    @Override
    public String encode(OutboxEvent event) {        // in your transaction, before the INSERT
        return cipher.encrypt(event.getPayload());
    }

    @Override
    public String decode(OutboxEvent storedEvent) {  // right before publishing
        return cipher.decrypt(storedEvent.getPayload());
    }
}
```

If `decode` throws, the attempt counts as a failed publish. Only the payload is transformed;
headers are stored as given, and `OutboxDeadEvent` and `OutboxAdministration` see the stored form.

## Compatibility and versioning

Cursus follows [semantic versioning](https://semver.org/). Everything outside an `*.internal`
package is public API, and so is every `quarkus.cursus.*` property, metric name and message
header; `*.internal` packages may change in any release.

**Cursus is at 0.x**, so the API isn't frozen yet: a minor release (0.6.0) may still change it,
and its release notes say what changed and how to migrate. A patch release (0.5.1) never breaks
anything. From 1.0.0 on, breaking changes wait for 2.0. Two things are fixed from the first
release regardless: the database schema only ever moves forward through new migration scripts,
and a stored event stays readable by every later release.

The bytecode targets Java 17; CI runs the full suite on JDK 17, 21 and 25 and a native build. Each
release is built against one Quarkus version and declares the minimum it supports in its extension
descriptor. Newer Quarkus versions are expected to work, but Quarkus doesn't promise compatibility
for the build-time APIs extensions use, so run your tests after a Quarkus upgrade.

See [CHANGELOG.md](CHANGELOG.md) for the changes in each release.

## Building from source

```bash
git clone https://github.com/DamianGrudzien/cursus.git
cd cursus
mvn install
```

The build needs JDK 17 or newer (a full JDK, not a JRE) and Docker for the Testcontainers-based
tests; `mvn install -DskipTests` skips them. The extensions live in `extensions/<name>/runtime`
and `extensions/<name>/deployment`, the end-to-end tests in `integration-tests/`, the load and
chaos tests in `stress/` (built only with `-Pstress`, see `stress/core/README.md`), and the
example application in `examples/quickstart`; `mvn -pl :cursus-core test` builds one module by
its artifactId.

## License

[MIT](LICENSE)

Cursus is an independent project. It is not affiliated with or endorsed by the Quarkus project or
the Commonhaus Foundation. Quarkus is a trademark of the Commonhaus Foundation.
