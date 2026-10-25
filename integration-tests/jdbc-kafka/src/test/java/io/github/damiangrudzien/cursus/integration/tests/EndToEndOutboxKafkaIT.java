package io.github.damiangrudzien.cursus.integration.tests;

import io.agroal.api.AgroalDataSource;
import io.github.damiangrudzien.cursus.core.model.OutboxEvent;
import io.github.damiangrudzien.cursus.kafka.KafkaOutboxEventPublisher;
import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.junit.QuarkusTest;
import jakarta.inject.Inject;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The end-to-end test of the full pattern in the running application, against real
 * infrastructure ({@code PackagedEndToEndIT} does the same from outside, against the packaged
 * jar and the native executable): {@code OutboxService.publish()} (JDBC, real PostgreSQL via Dev Services) →
 * {@code OutboxProcessor}'s scheduled claim/publish/persist cycle (see
 * {@code OutboxProcessingTransactions}) → a real Kafka broker (Testcontainers, via
 * {@link QuarkusTestResKafka} — not Quarkus's Kafka Dev Services, see that class's Javadoc for
 * why) → a plain {@link KafkaConsumer} reading the record back.
 * <p>
 * The other tests either stop at "the beans wire up" ({@link IntegrationTestIT}),
 * exercises {@code JdbcOutboxRepository} directly without going through {@code OutboxProcessor}
 * at all ({@code JdbcOutboxRepositoryTestIT}, which also runs with {@code quarkus.cursus.enabled=false}),
 * or uses an in-memory repository/publisher mock ({@code OutboxProcessorTest}). None of those
 * would catch a bug that only shows up when a real claim transaction commits, a real broker
 * genuinely acknowledges a send, and a real second transaction persists PUBLISHED afterwards.
 */
@QuarkusTest
@QuarkusTestResource(QuarkusTestResKafka.class)
class EndToEndOutboxKafkaIT {

    @Inject
    TransactionalTestPublisher publisher;

    @Inject
    AgroalDataSource dataSource;

    @ConfigProperty(name = "quarkus.cursus.kafka.producer.bootstrap-servers")
    String bootstrapServers;

    @Test
    void givenEventPublished_whenProcessorCycleRuns_thenKafkaReceivesItAndDbShowsPublished() throws Exception {
        String eventId = UUID.randomUUID().toString();
        String eventType = "E2EOrderCreated-" + UUID.randomUUID();
        String aggregateId = UUID.randomUUID().toString();

        OutboxEvent event = OutboxEvent.builder()
                .id(eventId)
                .eventType(eventType)
                .aggregateType("Order")
                .aggregateId(aggregateId)
                .payload("{\"orderId\":\"" + aggregateId + "\"}")
                .headers(Map.of("X-Correlation-Id", "corr-" + eventId))
                .build();

        publisher.publish(event);

        // Proves the full cycle committed: OutboxProcessingTransactions.claimBatch() claimed it,
        // the Kafka publish genuinely succeeded, and OutboxProcessingTransactions.persist()
        // committed PUBLISHED — not just that the in-memory OutboxEvent object was mutated.
        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertEquals("PUBLISHED", currentStatus(eventId)));

        ConsumerRecord<String, String> record = pollForRecord(eventType, Duration.ofSeconds(15));

        assertNotNull(record, "expected the outbox event to have been delivered to Kafka topic " + eventType);
        assertEquals(aggregateId, record.key(), "Kafka message key must be the aggregateId (preserves per-aggregate ordering)");
        assertEquals("{\"orderId\":\"" + aggregateId + "\"}", record.value());
        // ReversingPayloadTransformer (this module's stand-in for encryption at rest): the table
        // holds the encoded payload, Kafka got the decoded original.
        assertEquals(ReversingPayloadTransformer.reverse("{\"orderId\":\"" + aggregateId + "\"}"), storedPayload(eventId));
        assertEquals(eventId, headerValue(record, KafkaOutboxEventPublisher.HEADER_EVENT_ID));
        assertEquals("corr-" + eventId, headerValue(record, "X-Correlation-Id"));
    }

    /**
     * Chains (quarkus.cursus.ordering.max-events-per-aggregate=10 in this module) end to end: 30 events of
     * one aggregate, spread over three event types and so three topics — where Kafka's own
     * per-partition ordering can't help. First deliveries must still follow the aggregate's
     * order, which only holds because a chain's next event is sent after the previous one was
     * acknowledged: each record's broker-assigned CreateTime (set by the producer at send time)
     * must not go backwards along the sequence.
     */
    @Test
    void givenManyEventsOfOneAggregateAcrossTopics_whenPublishedInChains_thenAllArriveInAggregateOrder() throws Exception {
        String aggregateId = UUID.randomUUID().toString();
        // Short: outbox_events.id is VARCHAR(36), and ids here are "<run>-<seq>".
        String run = UUID.randomUUID().toString().substring(0, 8);
        List<String> topics = List.of("E2EChainA-" + run, "E2EChainB-" + run, "E2EChainC-" + run);
        Instant base = Instant.now().minusSeconds(1);
        List<OutboxEvent> events = new java.util.ArrayList<>();
        for (int seq = 0; seq < 30; seq++) {
            events.add(OutboxEvent.builder()
                    .id(run + "-" + seq)
                    .eventType(topics.get(seq % topics.size()))
                    .aggregateType("Order")
                    .aggregateId(aggregateId)
                    .payload(String.valueOf(seq))
                    // Deliberately *decreasing* createdAt: an aggregate's order is its insertion
                    // order (the seq column), never the application clock — so this must not
                    // reverse the delivery order.
                    .createdAt(base.minusMillis(seq))
                    .build());
        }

        publisher.publishAll(events);

        await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                assertEquals(30, countPublished(run)));

        Map<Integer, Long> createTimeBySeq = pollAll(topics, 30, Duration.ofSeconds(20));
        assertEquals(30, createTimeBySeq.size(), "every event must reach Kafka");
        for (int seq = 1; seq < 30; seq++) {
            assertTrue(createTimeBySeq.get(seq - 1) <= createTimeBySeq.get(seq),
                    "event " + seq + " was sent before event " + (seq - 1) + " of the same aggregate");
        }
    }

    private int countPublished(String idPrefix) throws Exception {
        try (var conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(
                     "SELECT COUNT(*) FROM outbox_events WHERE id LIKE ? AND status = 'PUBLISHED'")) {
            ps.setString(1, idPrefix + "-%");
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getInt(1);
            }
        }
    }

    // First delivery's CreateTime per sequence number (payload), across all given topics.
    private Map<Integer, Long> pollAll(List<String> topics, int expected, Duration timeout) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "e2e-chain-test-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        Map<Integer, Long> createTimeBySeq = new java.util.HashMap<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(topics);
            Instant deadline = Instant.now().plus(timeout);
            while (createTimeBySeq.size() < expected && Instant.now().isBefore(deadline)) {
                for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(500))) {
                    createTimeBySeq.putIfAbsent(Integer.parseInt(record.value()), record.timestamp());
                }
            }
        }
        return createTimeBySeq;
    }

    private String storedPayload(String eventId) throws Exception {
        try (var conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement("SELECT payload FROM outbox_events WHERE id = ?")) {
            ps.setString(1, eventId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getString(1) : null;
            }
        }
    }

    private String currentStatus(String eventId) throws Exception {
        try (var conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement("SELECT status FROM outbox_events WHERE id = ?")) {
            ps.setString(1, eventId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getString(1) : null;
            }
        }
    }

    private ConsumerRecord<String, String> pollForRecord(String topic, Duration timeout) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "e2e-test-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(topic));
            Instant deadline = Instant.now().plus(timeout);
            while (Instant.now().isBefore(deadline)) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                for (ConsumerRecord<String, String> record : records) {
                    return record;
                }
            }
            return null;
        }
    }

    private String headerValue(ConsumerRecord<String, String> record, String key) {
        Header header = record.headers().lastHeader(key);
        return header != null ? new String(header.value(), StandardCharsets.UTF_8) : null;
    }
}
