package io.github.quarkusoutbox.jdbc;

import io.github.quarkusoutbox.core.model.OutboxEvent;
import io.github.quarkusoutbox.core.spi.OutboxEventPublisher;
import jakarta.enterprise.context.ApplicationScoped;

@ApplicationScoped
public class NoopOutboxEventPublisher implements OutboxEventPublisher {

    @Override
    public void publish(OutboxEvent event) {
    }
}
