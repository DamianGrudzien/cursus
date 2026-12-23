# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project uses
[Semantic Versioning](https://semver.org/). Everything outside a `*.internal` package, every
`quarkus.cursus.*` property, metric name and message header is public API. While at 0.x, a minor
release may change it (listed under **Changed**/**Removed** with migration notes); patch releases
never do.

## [0.5.0] - 2026-12-23

First release. Requires Java 17+ and Quarkus 3.38+ (built against 3.38.3).

### Added

- `cursus-core`: the storage- and broker-agnostic core.
  - `OutboxService.publish()` writes an event in the caller's JTA transaction
    (`@Transactional(MANDATORY)`), so the event and the business data commit or roll back together.
  - A scheduled processor claims events, publishes them with no transaction open, and keeps
    draining while there is a backlog (`polling.drain-max-duration`). Events of one aggregate are
    delivered in order across instances (JDBC: given serialized writes per aggregate; MongoDB: by
    construction).
  - Several consecutive events of one aggregate can be claimed in one cycle
    (`ordering.max-events-per-aggregate`). They are published strictly one after another.
  - Retries with exponential backoff, capped at `retry.max-delay`. After `retry.max-attempts`
    failures (10 by default, about an hour and a half of attempts) an event becomes `DEAD`
    and is reported three ways: an ERROR log with MDC fields, the `cursus.events.dead` counter,
    and an async CDI `OutboxDeadEvent`. Due retries get up to half of each claimed batch, more
    when fewer new events are waiting, so neither retries nor new events can starve the other.
  - Stale-lease recovery after a crash, and release of the instance's own leases on graceful
    shutdown.
  - A cleanup job that deletes old `PUBLISHED` events (and, if enabled, old `DEAD` events).
  - Micrometer metrics and `cursus.backlog.*` gauges, named after Micrometer's conventions
    (`cursus.events.dead` with tags `event.type` and `aggregate.type`; in Prometheus
    `cursus_events_dead_total{event_type=…}`).
  - SPIs: `OutboxRepository`, `OutboxEventPublisher`, `OutboxPayloadTransformer` (e.g. payload
    encryption at rest), `OutboxAdministration` (count and browse events by status, requeue `DEAD`
    events),
    `OutboxStatsProvider`, `StaleLockRecoverable`, `StaleLockRelease`.
  - A Dev UI card in dev mode: backlog, `FAILED`/`DEAD` lists, and requeueing a `DEAD` event.
  - With `quarkus-opentelemetry`: `publish()` stores the trace context in the event's headers, each
    send is a `PRODUCER` span continuing it, and the message carries that span's context.
  - With `quarkus-smallrye-health`: a "Cursus outbox" readiness check reporting the backlog, DOWN
    only past the optional `health.max-oldest-pending-age` / `health.max-dead` thresholds.
  - Build-time validation of the configuration.
- `cursus-jdbc`: storage for PostgreSQL, MySQL and MariaDB. On MySQL/MariaDB the datasource must
  run at `READ COMMITTED` (a warning at startup otherwise: at `REPEATABLE READ` the claims' gap
  locks deadlock with concurrent outbox inserts).
  - Claims with `SELECT ... FOR UPDATE SKIP LOCKED` and leases.
  - PostgreSQL has its own claim queries. Their cost follows the batch size, not the backlog,
    and planner statistics can't change their plan, so they stay fast when the statistics are
    stale after a sudden backlog.
  - The table can be created at startup. Alternatively, use the bundled Flyway scripts
    (`db/flyway/{postgresql,mysql}`) or the Liquibase changelog.
  - `quarkus.cursus.jdbc.datasource` keeps the outbox in a named datasource.
- `cursus-mongodb`: storage for MongoDB (replica set).
  - `MongoOutboxService.publish(event, ClientSession)` writes inside the caller's own MongoDB
    transaction.
  - Feature parity with JDBC, including `OutboxAdministration`, the stats and the Dev UI.
  - `quarkus.cursus.mongodb.client` keeps the outbox in a named client's database.
- `cursus-kafka`: Kafka publisher.
  - The record key is the `aggregateId`.
  - The topic is the event type, optionally prefixed (`topic-prefix`) or combined with the
    aggregate type; the `_outbox_topic` header can override it when explicitly allowed.
  - Outbox headers are forwarded as Kafka headers, except the `_outbox_*` control headers; the
    standard `outbox-*` headers always carry the library's values.
  - The library's own producer is a qualified bean, so it never collides with a
    `KafkaProducer` the application produces itself.
- `cursus-rabbitmq`: RabbitMQ publisher (`quarkus.cursus.publisher.type=rabbitmq`).
  - Persistent messages on one exchange (declared by default), routing key resolved like Kafka's
    topic; an event counts as published once the broker confirmed it (publisher confirms).
  - `mandatory` by default: an unroutable message fails its attempt instead of being dropped.
  - Reconnects on the next publish, bounded by `publish.timeout`; fails fast while the broker
    blocks the connection.
- `cursus-bom`: import it once and leave the versions out of the `cursus-*` dependencies.
- `quarkus.cursus.repository.type` (default `jdbc`) and `quarkus.cursus.publisher.type` (default
  `kafka`) select the storage and the publisher module at build time; the build fails when the
  selected module isn't on the classpath.
- Native image support for the JDBC + Kafka, MongoDB + Kafka and JDBC + RabbitMQ setups, tested
  end to end.

[0.5.0]: https://github.com/DamianGrudzien/cursus/releases/tag/v0.5.0
