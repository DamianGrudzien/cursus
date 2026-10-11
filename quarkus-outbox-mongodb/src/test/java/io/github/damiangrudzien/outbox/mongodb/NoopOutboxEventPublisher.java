package io.github.damiangrudzien.outbox.mongodb;

import io.github.damiangrudzien.outbox.core.model.OutboxEvent;
import io.github.damiangrudzien.outbox.core.spi.OutboxEventPublisher;
import jakarta.enterprise.context.ApplicationScoped;

@ApplicationScoped
public class NoopOutboxEventPublisher implements OutboxEventPublisher {

    @Override
    public void publish(OutboxEvent event) {
    }
}
