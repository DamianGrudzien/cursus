package io.github.damiangrudzien.cursus.rabbitmq;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.GetResponse;
import io.github.damiangrudzien.cursus.core.config.OutboxConfig;
import io.github.damiangrudzien.cursus.core.model.OutboxEvent;
import io.github.damiangrudzien.cursus.core.spi.OutboxPublishException;
import io.github.damiangrudzien.cursus.rabbitmq.internal.RabbitmqConfirmingChannel;
import io.smallrye.config.SmallRyeConfig;
import io.smallrye.config.SmallRyeConfigBuilder;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The publisher against a real RabbitMQ (Testcontainers): confirms, returns of unroutable
 * messages, an unreachable broker, order, recovery from a channel error, and a connection the
 * broker blocks.
 */
class RabbitmqOutboxEventPublisherIT {

    private static GenericContainer<?> rabbit;
    private static Connection admin;
    private static Channel adminChannel;

    private final List<RabbitmqConfirmingChannel> opened = new ArrayList<>();

    @BeforeAll
    static void startBroker() throws Exception {
        rabbit = new GenericContainer<>("rabbitmq:4.1")
                .withExposedPorts(5672)
                .waitingFor(Wait.forLogMessage(".*Server startup complete.*", 1));
        rabbit.start();
        ConnectionFactory factory = new ConnectionFactory();
        factory.setUri(uri());
        admin = factory.newConnection("test-admin");
        adminChannel = admin.createChannel();
    }

    @AfterAll
    static void stopBroker() throws Exception {
        admin.close();
        rabbit.stop();
    }

    @AfterEach
    void closePublishers() {
        opened.forEach(RabbitmqConfirmingChannelAccess::close);
        opened.clear();
    }

    private static String uri() {
        return "amqp://guest:guest@" + rabbit.getHost() + ":" + rabbit.getMappedPort(5672) + "/%2F";
    }

    private RabbitmqOutboxEventPublisher publisher(Map<String, String> overrides) {
        Map<String, String> values = new HashMap<>(Map.of("quarkus.cursus.rabbitmq.uri", uri(),
                "quarkus.cursus.publish.timeout", "PT5S"));
        values.putAll(overrides);
        SmallRyeConfigBuilder builder = new SmallRyeConfigBuilder()
                .withMapping(OutboxConfig.class)
                .withMapping(OutboxRabbitmqConfig.class);
        values.forEach(builder::withDefaultValue);
        SmallRyeConfig config = builder.build();
        OutboxConfig outboxConfig = config.getConfigMapping(OutboxConfig.class);
        OutboxRabbitmqConfig rabbitConfig = config.getConfigMapping(OutboxRabbitmqConfig.class);
        RabbitmqConfirmingChannel channel = new RabbitmqConfirmingChannel(rabbitConfig, outboxConfig);
        opened.add(channel);
        return new RabbitmqOutboxEventPublisher(channel, rabbitConfig, outboxConfig);
    }

    private static String boundQueue(String exchange, String routingKey) throws Exception {
        adminChannel.exchangeDeclare(exchange, "topic", true);
        String queue = adminChannel.queueDeclare("q-" + UUID.randomUUID(), false, true, true, null).getQueue();
        adminChannel.queueBind(queue, exchange, routingKey);
        return queue;
    }

    private static OutboxEvent event(String aggregateId, String payload) {
        return OutboxEvent.builder().eventType("OrderCreated").aggregateType("Order")
                .aggregateId(aggregateId).payload(payload).headers(Map.of("correlation-id", "c-1")).build();
    }

    @Test
    void givenABoundQueue_whenPublishing_thenTheConfirmCompletesAndTheMessageArrivesWithItsMetadata() throws Exception {
        String exchange = "ex-" + UUID.randomUUID();
        String queue = boundQueue(exchange, "OrderCreated");
        OutboxEvent outboxEvent = event("order-1", "{\"id\":1}");

        publisher(Map.of("quarkus.cursus.rabbitmq.exchange", exchange)).publish(outboxEvent);

        GetResponse message = adminChannel.basicGet(queue, true);
        assertThat(message).isNotNull();
        assertThat(new String(message.getBody(), StandardCharsets.UTF_8)).isEqualTo("{\"id\":1}");
        assertThat(message.getProps().getMessageId()).isEqualTo(outboxEvent.getId());
        assertThat(message.getProps().getHeaders().get("outbox-aggregate-id").toString()).isEqualTo("order-1");
        assertThat(message.getProps().getHeaders().get("correlation-id").toString()).isEqualTo("c-1");
    }

    @Test
    void givenNoQueueBound_whenPublishingMandatory_thenTheAttemptFailsAsUnroutable() {
        RabbitmqOutboxEventPublisher publisher = publisher(Map.of("quarkus.cursus.rabbitmq.exchange", "ex-" + UUID.randomUUID()));

        assertThatThrownBy(() -> publisher.publishAsync(event("order-1", "{}")).get(5, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .cause().isInstanceOf(OutboxPublishException.class).hasMessageContaining("unroutable");
    }

    @Test
    void givenAnUnreachableBroker_whenPublishing_thenTheAttemptFailsWithoutBlocking() {
        RabbitmqOutboxEventPublisher publisher = publisher(Map.of("quarkus.cursus.rabbitmq.uri", "amqp://guest:guest@localhost:1/%2F"));

        long start = System.nanoTime();
        assertThatThrownBy(() -> publisher.publishAsync(event("order-1", "{}")).get(10, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .cause().isInstanceOf(OutboxPublishException.class).hasMessageContaining("Cannot open a RabbitMQ channel");
        assertThat(TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - start)).isLessThan(6);
    }

    @Test
    void givenOneAggregatesEventsPublishedOneAfterAnother_thenTheyArriveInOrder() throws Exception {
        String exchange = "ex-" + UUID.randomUUID();
        String queue = boundQueue(exchange, "OrderCreated");
        RabbitmqOutboxEventPublisher publisher = publisher(Map.of("quarkus.cursus.rabbitmq.exchange", exchange));

        for (int i = 0; i < 100; i++) {
            publisher.publishAsync(event("order-1", Integer.toString(i))).get(5, TimeUnit.SECONDS);
        }

        for (int i = 0; i < 100; i++) {
            assertThat(new String(adminChannel.basicGet(queue, true).getBody(), StandardCharsets.UTF_8))
                    .isEqualTo(Integer.toString(i));
        }
    }

    @Test
    void givenAChannelError_whenPublishingAgain_thenANewChannelIsOpened() throws Exception {
        String exchange = "ex-" + UUID.randomUUID();
        // An exchange that doesn't exist, not declared by the publisher: the broker closes the channel.
        RabbitmqOutboxEventPublisher publisher = publisher(Map.of("quarkus.cursus.rabbitmq.exchange", exchange,
                "quarkus.cursus.rabbitmq.declare-exchange", "false"));
        assertThatThrownBy(() -> publisher.publishAsync(event("order-1", "{}")).get(5, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .cause().isInstanceOf(OutboxPublishException.class);

        String queue = boundQueue(exchange, "OrderCreated");
        publisher.publishAsync(event("order-1", "after")).get(5, TimeUnit.SECONDS);

        assertThat(new String(adminChannel.basicGet(queue, true).getBody(), StandardCharsets.UTF_8)).isEqualTo("after");
    }

    @Test
    void givenTheBrokerBlocksConnections_whenPublishing_thenTheAttemptFailsInsteadOfBlocking() throws Exception {
        String exchange = "ex-" + UUID.randomUUID();
        boundQueue(exchange, "OrderCreated");
        RabbitmqOutboxEventPublisher publisher = publisher(Map.of("quarkus.cursus.rabbitmq.exchange", exchange));
        publisher.publish(event("order-1", "before"));
        try {
            rabbit.execInContainer("rabbitmqctl", "set_vm_memory_high_watermark", "0.0000001");
            // The broker only blocks a connection once it publishes; the first one may get through.
            boolean failedFast = false;
            for (int i = 0; i < 50 && !failedFast; i++) {
                try {
                    publisher.publishAsync(event("order-1", "during")).get(5, TimeUnit.SECONDS);
                    Thread.sleep(100);
                } catch (ExecutionException e) {
                    failedFast = e.getCause().getMessage().contains("blocking");
                } catch (java.util.concurrent.TimeoutException e) {
                    // the publish that ran into the alarm; the next ones fail fast
                }
            }
            assertThat(failedFast).as("a publish on a blocked connection fails at once").isTrue();
        } finally {
            rabbit.execInContainer("rabbitmqctl", "set_vm_memory_high_watermark", "0.4");
        }
    }

    /**
     * A connection that closes while the broker blocks it never gets its "unblocked": the block
     * must go with it, or every later publish would fail fast as "blocking" without ever
     * reconnecting - until the application restarts.
     */
    @Test
    void givenABlockedConnectionThatIsClosed_whenTheAlarmClears_thenPublishingReconnectsAndWorks() throws Exception {
        String exchange = "ex-" + UUID.randomUUID();
        String queue = boundQueue(exchange, "OrderCreated");
        RabbitmqOutboxEventPublisher publisher = publisher(Map.of("quarkus.cursus.rabbitmq.exchange", exchange,
                "quarkus.cursus.rabbitmq.connection-name", "blocked-then-closed"));
        publisher.publish(event("order-1", "before"));
        adminChannel.basicGet(queue, true);
        try {
            rabbit.execInContainer("rabbitmqctl", "set_vm_memory_high_watermark", "0.0000001");
            boolean blocked = false;
            for (int i = 0; i < 50 && !blocked; i++) {
                try {
                    publisher.publishAsync(event("order-1", "during")).get(5, TimeUnit.SECONDS);
                    Thread.sleep(100);
                } catch (ExecutionException e) {
                    blocked = e.getCause().getMessage().contains("blocking");
                } catch (java.util.concurrent.TimeoutException e) {
                    // the publish that ran into the alarm
                }
            }
            assertThat(blocked).as("the connection got blocked").isTrue();
            // Only the publisher's connection (its name is in the client properties): the test's
            // admin connection must stay. Prints one line per connection closed.
            var closed = rabbit.execInContainer("sh", "-c", "rabbitmqctl -q list_connections pid client_properties"
                    + " | grep blocked-then-closed | cut -f1"
                    + " | while read pid; do rabbitmqctl -q close_connection \"$pid\" 'closed while blocked' && echo closed; done");
            assertThat(closed.getStdout()).as("the publisher's connection was closed; " + closed.getStderr())
                    .contains("closed");
        } finally {
            rabbit.execInContainer("rabbitmqctl", "set_vm_memory_high_watermark", "0.4");
        }

        boolean delivered = false;
        for (int i = 0; i < 50 && !delivered; i++) {
            try {
                publisher.publishAsync(event("order-1", "after")).get(5, TimeUnit.SECONDS);
                delivered = true;
            } catch (ExecutionException e) {
                Thread.sleep(200);
            }
        }
        assertThat(delivered).as("publishing works again after the block and the closed connection").isTrue();
    }

    /**
     * A frozen broker (TCP open, nothing read): once the socket buffers are full, a blocking write
     * would hang until the heartbeat gives up on the connection - minutes, the processor's leases
     * expiring meanwhile. A hand-off may take at most about the publish timeout.
     */
    @Test
    void givenAFrozenBroker_whenPublishingUntilTheBuffersAreFull_thenNoHandOffBlocksPastThePublishTimeout() throws Exception {
        String exchange = "ex-" + UUID.randomUUID();
        boundQueue(exchange, "OrderCreated");
        RabbitmqOutboxEventPublisher publisher = publisher(Map.of("quarkus.cursus.rabbitmq.exchange", exchange,
                "quarkus.cursus.publish.timeout", "PT3S"));
        publisher.publish(event("order-1", "before"));
        String payload = "x".repeat(64 * 1024);
        var docker = rabbit.getDockerClient();
        docker.pauseContainerCmd(rabbit.getContainerId()).exec();
        try {
            long longestMillis = 0;
            boolean failed = false;
            for (int i = 0; i < 20_000 && !failed; i++) {
                long start = System.nanoTime();
                failed = publisher.publishAsync(event("order-1", payload)).isCompletedExceptionally();
                longestMillis = Math.max(longestMillis, TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start));
            }
            assertThat(failed).as("the write queue filled up and a publish gave up").isTrue();
            assertThat(longestMillis).as("longest hand-off, ms").isLessThan(5_000);
        } finally {
            docker.unpauseContainerCmd(rabbit.getContainerId()).exec();
        }
    }

    /** Test access to the package-private shutdown hook. */
    static final class RabbitmqConfirmingChannelAccess {
        static void close(RabbitmqConfirmingChannel channel) {
            try {
                var close = RabbitmqConfirmingChannel.class.getDeclaredMethod("close");
                close.setAccessible(true);
                close.invoke(channel);
            } catch (ReflectiveOperationException e) {
                throw new IllegalStateException(e);
            }
        }
    }
}
