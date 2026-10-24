package io.github.damiangrudzien.cursus.rabbitmq.it.tests;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import io.quarkus.test.common.QuarkusTestResourceLifecycleManager;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;

import java.util.Map;

/** A RabbitMQ broker (Testcontainers) for the application under test and the tests' own consumer. */
public class QuarkusTestResRabbitmq implements QuarkusTestResourceLifecycleManager {

    private static GenericContainer<?> rabbit;

    @Override
    public Map<String, String> start() {
        rabbit = new GenericContainer<>("rabbitmq:4.1")
                .withExposedPorts(5672)
                .waitingFor(Wait.forLogMessage(".*Server startup complete.*", 1));
        rabbit.start();
        return Map.of("quarkus.cursus.rabbitmq.uri", uri());
    }

    @Override
    public void stop() {
        if (rabbit != null) {
            rabbit.stop();
        }
    }

    static String uri() {
        return "amqp://guest:guest@" + rabbit.getHost() + ":" + rabbit.getMappedPort(5672) + "/%2F";
    }

    /** A connection for a test's own topology and consumer. */
    static Connection connect() throws Exception {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setUri(uri());
        return factory.newConnection("it-consumer");
    }

    /** Declares the application's exchange and an exclusive queue bound for {@code routingKeys}. */
    static String boundQueue(Channel channel, String... routingKeys) throws Exception {
        channel.exchangeDeclare("outbox-it", "topic", true);
        String queue = channel.queueDeclare("", false, true, true, null).getQueue();
        for (String routingKey : routingKeys) {
            channel.queueBind(queue, "outbox-it", routingKey);
        }
        return queue;
    }
}
