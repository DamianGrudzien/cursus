# quarkus-outbox-stress-app

A production-shaped consumer application for load-testing and chaos-testing the outbox library.
It is not a unit test: it runs as several replicas against real PostgreSQL and Kafka, generates
heavy business traffic, injects faults, and an independent Kafka consumer checks that every
guarantee the outbox claims still holds.

## What the app is

- **Business domain**: a small shop. `Order` aggregates move through `CREATED → PAID → SHIPPED`,
  and each step is its own transaction emitting one event (`OrderCreated`, `OrderPaid`,
  `OrderShipped`). `InventoryItem` aggregates (SKUs) receive `StockAdjusted` events and can be
  made deliberately hot. Business writes use Hibernate ORM Panache. `OutboxService.publish()`
  shares their JTA transaction, which is how a real consumer uses the library.
- **Schema**: managed by Flyway, using the library's own `db/flyway/postgresql` scripts plus
  this app's `V100+` scripts (`quarkus.outbox.jdbc.auto-create-table=false`). This also tests the
  migrations.
- **Routing**: every event carries `_outbox_topic` (`shop.orders` / `shop.inventory`) and is
  keyed by aggregate id. Per-aggregate order on Kafka only holds within one topic partition, so
  all events of one aggregate must go to the same topic.

## What gets verified (`GET /stress/report`)

| Check | Meaning | Severity |
|---|---|---|
| Atomicity | `SUM(event_seq)` of business rows == number of outbox rows, per aggregate type. Every mutation increments `event_seq` and writes exactly one outbox row, including when the transaction rolls back on purpose (`rollbackRate`). | FAIL |
| No phantoms | No event on Kafka lacks a committed outbox row. A phantom would be an event leaked from a rolled-back transaction. | FAIL |
| No loss | Every `PUBLISHED` row was seen on Kafka within 30 s. | FAIL |
| Ordering | Per aggregate, a first delivery never has a `seq` lower than one already delivered. | FAIL |
| Duplicates | The same event id delivered more than once. At-least-once allows this. | warning |
| Dead letters | Every `DEAD` row has an `OutboxDeadEvent` recorded by the `@ObservesAsync` handler. | warning |
| Blocked behind DEAD | PENDING/FAILED rows of an aggregate with a `DEAD` event. `quarkus.outbox.ordering.dead-blocks-aggregate=true` holds them back on purpose, so they don't count against "drained". | warning |
| Latency | End-to-end latency percentiles, from the business transaction to the consumer. | info |

The verifier is a raw `KafkaConsumer` with manual commits. It runs on exactly one replica
(`VERIFIER_ENABLED`) and stores its data in `verifier_*` tables, so the report is the same
from every replica and survives verifier restarts. The verifier's own re-reads, keyed by
topic/partition/offset, are never counted as outbox duplicates.

## Running it

### Automated (part of `mvn verify`)

`StressScenarioIT` runs a condensed scenario on one replica with Dev Services
(PostgreSQL + Kafka): 150 tx/s for 20 s with 5% rollbacks, 1% poison events, 10% injected
broker failures and 3% lost acks. It then asserts the whole report.

```
mvn -pl quarkus-outbox-stress-app -am verify
```

### Full cluster (docker-compose: 3 replicas + PostgreSQL + Kafka + Prometheus)

```
cd quarkus-outbox-stress-app
./scripts/stress.sh up          # mvn package + docker compose up
./scripts/stress.sh all         # every scenario below; exit code != 0 if any FAILs
./scripts/stress.sh steady      # ...or one scenario
./scripts/stress.sh report      # current verdict
./scripts/stress.sh down
```

`RATE` (tx/s per replica, default 300), `DURATION` (s, default 60) and `DRAIN_TIMEOUT`
(s, default 600) are environment variables. Each scenario resets the data, runs load, waits
until the outbox drains, prints the report and saves it to
`target/stress-report-<scenario>.json`.

| Scenario | What happens | Expected |
|---|---|---|
| `steady` | Load with 5% rollbacks, no faults | PASS, no duplicates |
| `flaky-broker` | 20% publish failures + 5% lost acks | PASS; retries, some duplicates |
| `kafka-outage` | Kafka paused for 30 s mid-load | PASS; backlog builds, then drains |
| `instance-crash` | app-2 hard-crashes (no lease release), app-3 shuts down gracefully, both restart | PASS; app-2's leases are recovered after `quarkus.outbox.jdbc.lease-duration` |
| `poison` | 1% of events can never be published | PASS; those go `DEAD`, are dead-lettered and block their order's later events until requeued |
| `slow-broker` | Every ack arrives after 12 s, beyond the 10 s publish timeout | PASS; duplicates expected |
| `hot-aggregates` | 90% of traffic on 5 SKUs | PASS; sub-second latency with draining on, minutes with `drain-max-duration=PT0S` (see below) |

Every scenario ends like an operator would: if anything is `DEAD`, the script marks it as fixed
on all replicas (poison events are let through from then on), requeues it through the library's
`JdbcOutboxRepository.requeueDeadEvent` (`POST /stress/dead/requeue`), and waits for the drain.
The verifier then checks that each requeued event still arrives before the later events of its
aggregate it was blocking. The pre-requeue numbers are saved to
`target/stress-dead-<scenario>.json`.

Crashes go through `POST /stress/crash` (`Runtime.halt`, no shutdown hooks) and
`POST /stress/shutdown` (graceful). The scripts avoid `docker kill`/`stop` on purpose, because
snap-packaged Docker with AppArmor refuses them ("cannot stop container: permission denied").
The Kafka outage uses `docker compose pause`, which does work there.

### Driving it manually

```
# one replica, Dev Services
mvn -pl quarkus-outbox-stress-app quarkus:dev

curl -X POST localhost:8080/stress/load -H 'Content-Type: application/json' \
     -d '{"ratePerSecond": 500, "durationSeconds": 120, "threads": 24, "rollbackRate": 0.05}'
curl -X PUT  localhost:8080/stress/chaos -H 'Content-Type: application/json' \
     -d '{"failureRate": 0.1, "ackLossRate": 0.02, "extraLatencyMs": 0}'
curl localhost:8080/stress/load      # generator progress
curl localhost:8080/stress/report    # verdict
curl localhost:8080/q/metrics | grep -E 'outbox_|stress_'
```

Load profile fields (all optional): `ratePerSecond` (0 = unthrottled), `durationSeconds`,
`threads`, `inventoryShare`, `hotSkus`, `rollbackRate`, `poisonRate`.

External HTTP load against the business API (`/shop/...`) can be generated with
`scripts/k6-orders.js`.

### Metrics

Besides the library's own `outbox_events_*` counters, the app exports
`stress_outbox_rows{status}`, `stress_outbox_oldest_undelivered_age_seconds` (the real outbox
lag), `stress_business_tx_seconds` (histogram), `stress_verifier_*`. In the cluster setup,
Prometheus runs on http://localhost:9090.

## Known behaviour the stress runs make visible

- **Per-aggregate throughput cap.** The outbox claims at most one event per aggregate per
  claim, which is how it keeps ordering. Without draining (`quarkus.outbox.polling.drain-max-duration=PT0S`)
  that means one event per aggregate per polling interval: `hot-aggregates` then shows
  p50/p95 of ~134 s/287 s. With draining on (the default), one scheduled run keeps claiming
  back to back while there is work, so the cap becomes one event per cycle round-trip and the
  same scenario runs at p50/p95 of ~0.4 s/0.8 s.
- **Sub-second polling is not supported.** For `quarkus.outbox.polling.interval` values below 1 s,
  Quarkus Scheduler only logs a warning ("An every() value less than 1000 ms is not
  supported"), so use 1 s or more.
- **The library logs every saved/published event at INFO.** Under load that means thousands
  of lines per second, so this app sets the library's category to `WARN`.
