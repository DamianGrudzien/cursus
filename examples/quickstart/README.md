# Cursus quickstart

A small shop on Quarkus: `POST /orders` stores an order (Hibernate ORM with Panache) and its
`OrderCreated` event in **one transaction**; Cursus publishes the event to Kafka; a consumer
(SmallRye Reactive Messaging) ships the order, skipping redeliveries by event id.

```
POST /orders ──▶ ShopOrder + outbox row ──(Cursus)──▶ Kafka "OrderCreated" ──▶ ShippingConsumer
                 one transaction                                                Shipment + ProcessedEvent
```

## Run it

Docker is all you need: Dev Services start PostgreSQL and Kafka. In a clone of this repository,
install the library once first, since the example uses its current development version:

```bash
mvn install -DskipTests          # in the repository root
cd examples/quickstart
mvn quarkus:dev
```

```bash
curl -i -H 'Content-Type: application/json' -d '{"customer":"Ada","total":42.00}' localhost:8080/orders
```

The log shows `Shipping order 1 for Ada` about a second later. Worth a look meanwhile:

- the **Cursus - Core** card in the Dev UI (<http://localhost:8080/q/dev-ui>) — backlog, FAILED
  and DEAD events;
- readiness (<http://localhost:8080/q/health/ready>) — the "Cursus outbox" check;
- `mvn verify` runs `OrderFlowTest`, the same flow as a test.

## The parts that matter

- [`OrderResource`](src/main/java/io/github/damiangrudzien/cursus/example/OrderResource.java) —
  `order.persist()` and `outbox.publish(...)` in one `@Transactional` method. If the transaction
  rolls back, the event is never sent.
- [`ShippingConsumer`](src/main/java/io/github/damiangrudzien/cursus/example/ShippingConsumer.java)
  — Cursus delivers at least once, so the consumer records the `outbox-event-id` header in its own
  transaction and skips an id it has seen.
- [`application.properties`](src/main/resources/application.properties) — the outbox needs no
  configuration at all; the polling interval is lowered only to make the demo snappy.

## Use it as a starting point

Copy this directory, set `cursus.version` in `pom.xml` to a released version, and it builds on its
own. For production, replace Dev Services with your database and broker, and let Flyway or
Liquibase own the outbox table (see the main README's "Database schema").
