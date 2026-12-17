package io.github.damiangrudzien.cursus.stress.verify;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.Delivery;
import io.github.damiangrudzien.cursus.stress.shop.Shop;
import io.github.damiangrudzien.cursus.stress.shop.StressEvents;
import io.quarkus.arc.properties.IfBuildProperty;
import jakarta.enterprise.context.ApplicationScoped;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.jboss.logging.Logger;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

/**
 * The verifier on RabbitMQ: one durable queue per shop topic ({@code shop.orders},
 * {@code shop.inventory}), bound with that name as the routing key (see {@link RabbitmqTopology}),
 * consumed with manual acks by this one consumer - one queue and one consumer per aggregate type,
 * the topology under which RabbitMQ keeps an aggregate's order.
 * <p>
 * A delivery is identified as (queue, connection generation, delivery tag): delivery tags restart
 * on every channel, and a message delivered again on a new connection (verifier restart, rewind) is
 * a new physical delivery - counted as a duplicate if it had been stored already, which
 * at-least-once allows.
 */
@ApplicationScoped
@IfBuildProperty(name = "stress.broker", stringValue = "rabbitmq")
public class RabbitmqVerifierSource implements VerifierSource {

    private static final Logger log = Logger.getLogger(RabbitmqVerifierSource.class);
    private static final int MAX_BATCH = 1000;

    /** {@code delivery} is null for the {@link #wakeup()} marker. */
    private record Received(String queue, Delivery delivery, int generation) {
    }

    @ConfigProperty(name = "quarkus.cursus.rabbitmq.uri")
    String uri;

    private final BlockingQueue<Received> inbox = new LinkedBlockingQueue<>();
    private BooleanSupplier running = () -> false;
    private Connection connection;
    private Channel channel;
    private int generation;
    private long lastTag = -1;

    @Override
    public void open(BooleanSupplier running) {
        this.running = running;
        while (running.getAsBoolean()) {
            try {
                ConnectionFactory factory = new ConnectionFactory();
                factory.setUri(uri);
                connection = factory.newConnection("stress-verifier");
                channel = connection.createChannel();
                RabbitmqTopology.declare(channel);
                channel.basicQos(MAX_BATCH);
                int current;
                do {
                    current = ThreadLocalRandom.current().nextInt(1, Integer.MAX_VALUE);
                } while (current == generation);
                generation = current;
                int ofThisConnection = current;
                for (String queue : Shop.TOPICS) {
                    channel.basicConsume(queue, false,
                            (tag, delivery) -> inbox.add(new Received(queue, delivery, ofThisConnection)), tag -> { });
                }
                return;
            } catch (Exception e) {
                log.warnf("Cannot consume from RabbitMQ yet: %s", e.getMessage());
                VerifierSource.sleep(2000);
            }
        }
    }

    @Override
    public List<ReceivedEvent> poll(Duration timeout) {
        List<Received> received = new ArrayList<>();
        try {
            Received first = inbox.poll(timeout.toMillis(), TimeUnit.MILLISECONDS);
            if (first == null) {
                return List.of();
            }
            received.add(first);
            inbox.drainTo(received, MAX_BATCH - 1);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return List.of();
        }
        List<ReceivedEvent> batch = new ArrayList<>(received.size());
        for (Received r : received) {
            // The wakeup() marker, or a delivery of a closed connection (the broker requeued it).
            if (r.delivery() == null || r.generation() != generation) {
                continue;
            }
            lastTag = Math.max(lastTag, r.delivery().getEnvelope().getDeliveryTag());
            ReceivedEvent parsed = parse(r);
            if (parsed != null) {
                batch.add(parsed);
            }
        }
        return batch;
    }

    @Override
    public void commit() {
        if (lastTag < 0) {
            return;
        }
        try {
            channel.basicAck(lastTag, true);
        } catch (IOException e) {
            throw new IllegalStateException("Cannot ack verifier deliveries", e);
        }
        lastTag = -1;
    }

    /**
     * Reconnects: closing the connection requeues every unacknowledged delivery, in queue order.
     * Requeuing only the last poll's would let the deliveries already waiting in the inbox be
     * stored ahead of them - an ordering violation the outbox didn't cause.
     */
    @Override
    public void rewind() {
        lastTag = -1;
        close();
        open(running);
    }

    @Override
    public void wakeup() {
        inbox.add(new Received(null, null, 0));
    }

    @Override
    public void close() {
        try {
            if (connection != null && connection.isOpen()) {
                connection.close(5000);
            }
        } catch (IOException e) {
            log.debugf(e, "Closing the verifier's RabbitMQ connection");
        }
    }

    private ReceivedEvent parse(Received r) {
        Map<String, Object> headers = r.delivery().getProperties().getHeaders();
        String eventId = header(headers, "outbox-event-id");
        String aggregateType = header(headers, "outbox-aggregate-type");
        String aggregateId = header(headers, "outbox-aggregate-id");
        String seq = header(headers, StressEvents.HEADER_SEQ);
        String createdAt = header(headers, StressEvents.HEADER_CREATED_AT_MS);
        if (eventId == null || aggregateType == null || aggregateId == null || seq == null || createdAt == null) {
            log.warnf("Skipping message without outbox headers on %s", r.queue());
            return null;
        }
        return new ReceivedEvent(r.queue(), generation, r.delivery().getEnvelope().getDeliveryTag(), eventId,
                aggregateType, aggregateId, Long.parseLong(seq), Long.parseLong(createdAt));
    }

    private static String header(Map<String, Object> headers, String name) {
        Object value = headers == null ? null : headers.get(name);
        if (value == null) {
            return null;
        }
        return value instanceof byte[] bytes ? new String(bytes, StandardCharsets.UTF_8) : value.toString();
    }
}
