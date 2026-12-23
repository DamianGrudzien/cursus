# Cursus stress tests

Production-shaped consumer applications for load-testing and chaos-testing the outbox library.
A test tool only: the control endpoints (`/stress/*`, including crash, shutdown and reset) have no
authentication — run it locally or in a throwaway environment, never where anyone else can reach it.
They are not unit tests: each runs as several replicas against a real storage and broker (Kafka or
RabbitMQ), generates heavy business traffic, injects faults, and an independent consumer of the
broker checks that every guarantee the outbox claims still holds.

## Modules

| Module | What it is |
|---|---|
| `cursus-stress-core` | The harness, storage-agnostic: load generator, chaos publisher decorator, the verifier and its database, the report, the control API (`/stress/*`, `/shop/*`), the scenario script and the shared docker-compose services. Not an app on its own. |
| `cursus-stress-jdbc` | The stress app on **PostgreSQL**: Hibernate ORM Panache entities sharing the JTA transaction with `OutboxService`, schema from the library's own Flyway scripts plus the shop's `V100+` (`quarkus.cursus.jdbc.auto-create-table=false`, which also tests the migrations). |
| `cursus-stress-mysql`, `cursus-stress-mariadb` | The same JDBC app on **MySQL 8.4** / **MariaDB 11.4**: `cursus-stress-jdbc`'s code compiled against their driver (build-helper), the library's MySQL Flyway scripts, `READ COMMITTED` (see the main README). |
| `cursus-stress-mongodb` | The stress app on a **MongoDB replica set**: business documents written in the same `ClientSession` transaction as `MongoOutboxService.publish`, through `withTransaction`. |
| `cursus-stress-rabbitmq` | The PostgreSQL app publishing to **RabbitMQ** (`cursus-stress-jdbc`'s code and schema, `publisher.type=rabbitmq`, with `cursus-kafka` on the classpath too); the verifier reads one queue per shop topic (`stress.broker=rabbitmq`). |

A stress app is the harness plus one storage module plus two small classes implementing the
harness's ports:

- **`ShopStore`** - the business transactions. Each changes one aggregate, increments its
  `eventSeq` and publishes exactly one outbox event carrying that value, in the same transaction;
  writes of one aggregate are serialized (a row lock on JDBC, the document write conflict on
  MongoDB).
- **`StorageInspector`** - what the report reads from the storage under test: outbox events per
  status, the business-vs-outbox counts from one consistent snapshot, and every outbox event in id
  order.

Adding a storage (another database, a third storage module, ...) means a new `stress/<storage>` module (`cursus-stress-<storage>`)
with those two classes, an `application.properties` and a `docker-compose.yml` that includes
`stress/core/docker-compose.common.yml`. The scenarios, checks and script stay as they are.

## The business domain

A small shop, the same on every storage. `Order` aggregates move through
`CREATED → PAID → SHIPPED`, and each step is its own transaction emitting one event
(`OrderCreated`, `OrderPaid`, `OrderShipped`). `InventoryItem` aggregates (SKUs) receive
`StockAdjusted` events and can be made deliberately hot. Every event carries `_outbox_topic`
(`shop.orders` / `shop.inventory`) and is keyed by aggregate id: per-aggregate order on Kafka only
holds within one topic partition, so all events of one aggregate must go to the same topic.

## What gets verified (`GET /stress/report`)

| Check | Meaning | Severity |
|---|---|---|
| Atomicity | Each business record's `eventSeq` == its number of outbox events (and the sums per aggregate type). Every mutation increments `eventSeq` and writes exactly one outbox event, including when the transaction rolls back on purpose (`rollbackRate`). | FAIL |
| No phantoms | No event on the broker lacks a committed outbox event. A phantom would be an event leaked from a rolled-back transaction. | FAIL |
| No loss | Every `PUBLISHED` event was seen on the broker within 30 s. | FAIL |
| Ordering | Per aggregate, a first delivery never has a `seq` lower than one already delivered. | FAIL |
| Duplicates | The same event id delivered more than once. At-least-once allows this. | warning |
| Dead letters | Every `DEAD` event has an `OutboxDeadEvent` recorded by the `@ObservesAsync` handler. | warning (`poison` and `StressScenarioIT` fail on it) |
| Blocked behind DEAD | PENDING/FAILED events of an aggregate with a `DEAD` event. `quarkus.cursus.ordering.dead-blocks-aggregate=true` holds them back on purpose, so they don't count against "drained". | warning |
| Latency | End-to-end latency percentiles, from the business transaction to the consumer. | info |

The verifier is the broker's raw client with manual acknowledgement (a `VerifierSource`: a
`KafkaConsumer` with manual commits, or a RabbitMQ consumer with manual acks on one queue per shop
topic, chosen by `stress.broker`). It runs on exactly one replica
(`VERIFIER_ENABLED`) and stores what it receives in **its own PostgreSQL database** (datasource
`verifier`, schema `db/verifier`), never in the storage under test - an observer that shares
nothing with the system it checks, and the same code for every storage. The report therefore
reads two databases: the storage's numbers come from one snapshot there, and the delivery checks
merge the storage's outbox events with the verifier's events, both walked in id order, so no id
set is ever held in memory. On Kafka the verifier's own re-reads, keyed by topic/partition/offset,
are never counted as outbox duplicates; on RabbitMQ a message stored once and delivered again on a
new connection is.

## Running it

### Automated (`mvn verify -Pstress`)

Each stress app runs `StressScenarioIT` (the shared `StressScenarioCheck`, from
`cursus-stress-core`'s test-jar) on one replica with Dev Services - its storage, the verifier's
PostgreSQL and the broker: 150 tx/s for 20 s with 5% rollbacks, 1% poison events, 10% injected broker
failures and 3% lost acks. It then asserts the whole report.

```
mvn -Pstress -pl :cursus-stress-jdbc -am verify      # or :cursus-stress-mysql, -mariadb, -mongodb, -rabbitmq
```

### Full cluster (docker-compose: 3 replicas + storage + broker + verifier database + Prometheus)

`STORAGE` selects the app: `jdbc` (PostgreSQL, the default), `mysql`, `mariadb`, `mongodb`, or
`rabbitmq` (PostgreSQL publishing to RabbitMQ instead of Kafka).

```
stress/core/scripts/stress.sh up                  # mvn package + docker compose up
stress/core/scripts/stress.sh all                 # the scenarios below not marked otherwise; exit code != 0 if any fails
stress/core/scripts/stress.sh steady              # ...or one scenario
stress/core/scripts/stress.sh report              # current verdict
stress/core/scripts/stress.sh down

STORAGE=mongodb stress/core/scripts/stress.sh up  # the same against MongoDB
```

`RATE` (tx/s per replica, default 300), `DURATION` (s, default 60), `DRAIN_TIMEOUT`
(s, default 600) and the rest are environment variables; `stress.sh help` lists them all, including
`KAFKA_TOPOLOGY=kafka-cluster` (three brokers) and `NET_DELAY` for production-like runs. Each
scenario resets the data, runs load, waits until the outbox drains, prints the report and saves it
to `stress/<storage>/target/stress-report-<scenario>.json`. A scenario fails on a FAIL verdict and
on an outbox that doesn't drain within `DRAIN_TIMEOUT`.

| Scenario | What happens | Expected |
|---|---|---|
| `steady` | Load with 5% rollbacks, no faults | PASS, no duplicates |
| `flaky-broker` | 20% publish failures + 5% lost acks | PASS; retries, some duplicates |
| `broker-outage` (alias `kafka-outage`) | The broker paused for 30 s mid-load | PASS; backlog builds, then drains |
| `instance-crash` | app-2 hard-crashes (no lease release), app-3 shuts down gracefully, both restart | PASS; app-2's leases expire and are recovered (the report's `recoveredLeases`) |
| `poison` | 1% of events can never be published | PASS; those go `DEAD`, are dead-lettered and block their order's later events until requeued |
| `slow-broker` | Every ack arrives after 12 s, beyond the 10 s publish timeout | PASS; duplicates allowed |
| `hot-aggregates` | 90% of traffic on 5 SKUs | PASS; latency depends on draining and chains (see below) |
| `long-outage` | The broker paused for `OUTAGE_SECONDS` (default 180) right after a burst of load: every send waits for the publish timeout (on Kafka the producers lose their cluster metadata and block for `max.block.ms`) | PASS, nothing `DEAD` and no lease recovered: a cycle stops handing events off at its deadline |
| `cold-start-outage` | The broker paused before the load (sends fail fast, attempt after attempt), then app-2 and app-3 restarted while it is still down (fresh publishers that can't connect), 60 s more | PASS, nothing `DEAD` (the retry schedule, capped at `retry.max-delay`, outlasts the outage) and no lease recovered |
| `hot-aggregates-heavy` (not in `all`) | `HOT_RATE` (default 100 tx/s per replica), 90% on 5 SKUs: far more per SKU than one event per claim | PASS; with chains of one (`MAX_EVENTS_PER_AGGREGATE=1`) the per-SKU backlog grows for the whole run |
| `hot-aggregates-chaos` (not in `all`) | The same with 10% publish failures, 3% lost acks and 5% rollbacks: chains cut short mid-way | PASS; ordering holds |
| `saturation` (not in `all`) | Rising load steps (`SAT_RATES`, `SAT_STEP` s each), then the backlog drained without load | Committed/s vs published/s per step and the drain rate, in `target/saturation[-LABEL].txt`; then PASS |

Under `KAFKA_TOPOLOGY=kafka-cluster` the outage scenarios pause all three brokers.

Every scenario ends like an operator would: if anything is `DEAD`, the script marks it as fixed
on all replicas (poison events are let through from then on), requeues it through the library's
`OutboxAdministration.requeueDeadEvent` (`POST /stress/dead/requeue`), and waits for the drain.
The verifier then checks that each requeued event still arrives before the later events of its
aggregate it was blocking. The pre-requeue numbers are saved to
`target/stress-dead-<scenario>.json`.

Crashes go through `POST /stress/crash` (`Runtime.halt`, no shutdown hooks) and
`POST /stress/shutdown` (graceful). The scripts avoid `docker kill`/`stop` on purpose, because
snap-packaged Docker with AppArmor refuses them ("cannot stop container: permission denied").
The broker outages use `docker compose pause`, which does work there.

### Driving it manually

```
# one replica, Dev Services
mvn -Pstress -pl :cursus-stress-jdbc quarkus:dev     # or :cursus-stress-mongodb

curl -X POST localhost:8080/stress/load -H 'Content-Type: application/json' \
     -d '{"ratePerSecond": 500, "durationSeconds": 120, "threads": 24, "rollbackRate": 0.05}'
curl -X PUT  localhost:8080/stress/chaos -H 'Content-Type: application/json' \
     -d '{"failureRate": 0.1, "ackLossRate": 0.02, "extraLatencyMs": 0}'
curl localhost:8080/stress/load      # generator progress
curl localhost:8080/stress/report    # verdict
curl localhost:8080/q/metrics | grep -E 'cursus_|stress_'
```

Load profile fields (all optional): `ratePerSecond` (0 = unthrottled), `durationSeconds`,
`threads`, `inventoryShare`, `hotSkus`, `rollbackRate`, `poisonRate`, `payloadBytes` (extra random
payload per event).

External HTTP load against the business API (`/shop/...`) can be generated with
`scripts/k6-orders.js`.

### Metrics

Besides the library's own `cursus_*` metrics, the apps export `stress_outbox_rows{status}`,
`stress_outbox_oldest_undelivered_age_seconds` (the real outbox lag: PENDING, PROCESSING or
FAILED), `stress_business_tx_seconds` (histogram), `stress_verifier_*`. In the cluster setup,
Prometheus runs on http://localhost:9090.

## Known behaviour the stress runs make visible

- **Per-aggregate throughput cap.** A claim takes at most one chain of consecutive events per
  aggregate (`quarkus.cursus.ordering.max-events-per-aggregate`), which is how it keeps ordering.
  Without draining (`quarkus.cursus.polling.drain-max-duration=PT0S`) and with chains of one, that
  means one event per aggregate per polling interval, and `hot-aggregates` shows minutes of
  latency. With draining on (the default), one scheduled run keeps claiming back to back while
  there is work.
- **Sub-second polling is not supported.** For `quarkus.cursus.polling.interval` values below 1 s,
  Quarkus Scheduler only logs a warning ("An every() value less than 1000 ms is not
  supported"), so use 1 s or more.
