package io.github.damiangrudzien.outbox.mongodb.it.tests;

import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.common.http.TestHTTPResource;
import io.quarkus.test.junit.QuarkusIntegrationTest;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.URL;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Black-box end-to-end test of the <em>packaged</em> MongoDB application: the runnable jar in a
 * normal build, the native executable with {@code -Dnative}. Nothing is injected — events go in
 * through {@code PublishResource} (HTTP, the consumer's own {@code ClientSession} transaction) and
 * are checked where they come out (Kafka), so the whole path runs inside the packaged artifact: the
 * session insert with the counter-allocated {@code seq}, the scheduled claim in the repository's own
 * transaction (chains), the Kafka producer, and the persisted outcome. That's what native
 * compilation can break (reflection, resources, class initialization) without any JVM-mode test
 * noticing.
 */
@QuarkusIntegrationTest
@QuarkusTestResource(QuarkusTestResKafka.class)
class PackagedEndToEndIT {

    @TestHTTPResource("/outbox-it/events")
    URL eventsUrl;

    @Test
    void eventsOfOneAggregateAcrossTopics_arriveOnKafkaInAggregateOrder() throws Exception {
        String run = UUID.randomUUID().toString().substring(0, 8);
        String aggregateId = UUID.randomUUID().toString();
        List<String> topics = List.of("PkgA-" + run, "PkgB-" + run, "PkgC-" + run);
        Instant base = Instant.now();

        StringBuilder body = new StringBuilder("[");
        for (int seq = 0; seq < 20; seq++) {
            if (seq > 0) body.append(',');
            body.append("""
                    {"id":"%s-%d","eventType":"%s","aggregateId":"%s","payload":"%d","createdAt":"%s"}"""
                    .formatted(run, seq, topics.get(seq % topics.size()), aggregateId, seq, base.minusMillis(seq)));
        }
        body.append(']');

        HttpResponse<String> response = HttpClient.newHttpClient().send(
                HttpRequest.newBuilder(URI.create(eventsUrl.toString()))
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString(body.toString()))
                        .build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(204, response.statusCode(), response.body());

        Map<Integer, Long> createTimeBySeq = pollAll(topics, 20, Duration.ofSeconds(30));
        assertEquals(20, createTimeBySeq.size(), "every event must reach Kafka");
        for (int seq = 1; seq < 20; seq++) {
            assertTrue(createTimeBySeq.get(seq - 1) <= createTimeBySeq.get(seq),
                    "event " + seq + " was sent before event " + (seq - 1) + " of the same aggregate");
        }
    }

    private static Map<Integer, Long> pollAll(List<String> topics, int expected, Duration timeout) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, QuarkusTestResKafka.bootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "packaged-e2e-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        Map<Integer, Long> createTimeBySeq = new HashMap<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(new ArrayList<>(topics));
            Instant deadline = Instant.now().plus(timeout);
            while (createTimeBySeq.size() < expected && Instant.now().isBefore(deadline)) {
                for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(500))) {
                    createTimeBySeq.putIfAbsent(Integer.parseInt(record.value()), record.timestamp());
                }
            }
        }
        return createTimeBySeq;
    }
}
