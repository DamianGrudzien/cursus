package io.github.damiangrudzien.cursus.rabbitmq.it.tests;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.GetResponse;
import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.common.http.TestHTTPResource;
import io.quarkus.test.junit.QuarkusIntegrationTest;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.URL;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Black-box end-to-end test of the <em>packaged</em> application (the runnable jar, or the native
 * executable with {@code -Dnative}): events go in through {@code PublishResource} (HTTP, the
 * consumer's own transaction) and are checked where they come out (a RabbitMQ queue) - the JDBC
 * insert, the scheduled claim with chains, the confirming RabbitMQ channel and the persisted
 * outcome all run inside the packaged artifact.
 */
@QuarkusIntegrationTest
@QuarkusTestResource(QuarkusTestResRabbitmq.class)
class PackagedEndToEndIT {

    @TestHTTPResource("/outbox-it/events")
    URL eventsUrl;

    @Test
    void eventsOfOneAggregateUnderSeveralRoutingKeys_arriveInTheQueueInAggregateOrder() throws Exception {
        String run = UUID.randomUUID().toString().substring(0, 8);
        String aggregateId = UUID.randomUUID().toString();
        List<String> eventTypes = List.of("PkgA-" + run, "PkgB-" + run, "PkgC-" + run);

        try (Connection connection = QuarkusTestResRabbitmq.connect(); Channel channel = connection.createChannel()) {
            // Bound before anything is published: with mandatory (the default) an unroutable
            // message fails its attempt instead of being delivered later.
            String queue = QuarkusTestResRabbitmq.boundQueue(channel, eventTypes.toArray(String[]::new));

            Instant base = Instant.now();
            StringBuilder body = new StringBuilder("[");
            for (int seq = 0; seq < 20; seq++) {
                if (seq > 0) body.append(',');
                body.append("""
                        {"id":"%s-%d","eventType":"%s","aggregateId":"%s","payload":"%d","createdAt":"%s"}"""
                        .formatted(run, seq, eventTypes.get(seq % eventTypes.size()), aggregateId, seq, base.minusMillis(seq)));
            }
            body.append(']');
            HttpResponse<String> response = HttpClient.newHttpClient().send(
                    HttpRequest.newBuilder(URI.create(eventsUrl.toString()))
                            .header("Content-Type", "application/json")
                            .POST(HttpRequest.BodyPublishers.ofString(body.toString()))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(204, response.statusCode(), response.body());

            List<Integer> received = new ArrayList<>();
            long deadline = System.currentTimeMillis() + 30_000;
            while (received.size() < 20 && System.currentTimeMillis() < deadline) {
                GetResponse message = channel.basicGet(queue, true);
                if (message == null) {
                    Thread.sleep(200);
                    continue;
                }
                received.add(Integer.parseInt(new String(message.getBody(), StandardCharsets.UTF_8)));
            }
            List<Integer> expected = new ArrayList<>();
            for (int seq = 0; seq < 20; seq++) {
                expected.add(seq);
            }
            assertEquals(expected, received, "every event, in the aggregate's order");
        }
    }
}
