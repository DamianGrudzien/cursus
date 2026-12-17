package io.github.damiangrudzien.cursus.stress.verify;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import io.github.damiangrudzien.cursus.stress.shop.Shop;
import io.quarkus.arc.properties.IfBuildProperty;
import io.quarkus.runtime.StartupEvent;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import org.eclipse.microprofile.config.Config;
import org.eclipse.microprofile.config.ConfigProvider;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.jboss.logging.Logger;

import java.io.IOException;
import java.util.Locale;

/**
 * Declares the stress topology on RabbitMQ at startup, on every replica: the outbox exchange,
 * one durable queue per shop topic, each bound with the topic as routing key (the events carry it
 * in {@code _outbox_routing_key}). Every replica, not only the verifier's, because the library
 * publishes mandatory: an event published before its queue exists would fail as unroutable.
 */
@ApplicationScoped
@IfBuildProperty(name = "stress.broker", stringValue = "rabbitmq")
public class RabbitmqTopology {

    private static final Logger log = Logger.getLogger(RabbitmqTopology.class);

    @ConfigProperty(name = "quarkus.cursus.rabbitmq.uri")
    String uri;

    void declareAtStartup(@Observes StartupEvent event) {
        Thread thread = new Thread(() -> {
            for (int attempt = 0; attempt < 60; attempt++) {
                try {
                    ConnectionFactory factory = new ConnectionFactory();
                    factory.setUri(uri);
                    try (Connection connection = factory.newConnection("stress-topology");
                         Channel channel = connection.createChannel()) {
                        declare(channel);
                    }
                    log.info("Stress RabbitMQ topology declared");
                    return;
                } catch (Exception e) {
                    log.warnf("Cannot declare the stress RabbitMQ topology yet: %s", e.getMessage());
                    VerifierSource.sleep(2000);
                }
            }
        }, "stress-topology");
        thread.setDaemon(true);
        thread.start();
    }

    static void declare(Channel channel) throws IOException {
        Config config = ConfigProvider.getConfig();
        String exchange = config.getOptionalValue("quarkus.cursus.rabbitmq.exchange", String.class).orElse("outbox");
        // The library's exchange-type is an enum (DIRECT, TOPIC, ...); RabbitMQ names them in lower case.
        String type = config.getOptionalValue("quarkus.cursus.rabbitmq.exchange-type", String.class).orElse("topic");
        channel.exchangeDeclare(exchange, type.toLowerCase(Locale.ROOT), true);
        for (String topic : Shop.TOPICS) {
            channel.queueDeclare(topic, true, false, false, null);
            channel.queueBind(topic, exchange, topic);
        }
    }
}
