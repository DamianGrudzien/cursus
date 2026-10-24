package io.github.damiangrudzien.cursus.stress;

import io.quarkus.test.common.QuarkusTestResourceLifecycleManager;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;

import java.util.Map;

/** RabbitMQ for the scenario test (there are no Dev Services for it without quarkus-messaging-rabbitmq). */
public class QuarkusTestResRabbitmq implements QuarkusTestResourceLifecycleManager {

    private GenericContainer<?> rabbit;

    @Override
    public Map<String, String> start() {
        rabbit = new GenericContainer<>("rabbitmq:4.1")
                .withExposedPorts(5672)
                .waitingFor(Wait.forLogMessage(".*Server startup complete.*", 1));
        rabbit.start();
        return Map.of("quarkus.cursus.rabbitmq.uri",
                "amqp://guest:guest@" + rabbit.getHost() + ":" + rabbit.getMappedPort(5672) + "/%2F");
    }

    @Override
    public void stop() {
        if (rabbit != null) {
            rabbit.stop();
        }
    }
}
