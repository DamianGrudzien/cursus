package io.github.damiangrudzien.cursus.mongodb;

import io.github.damiangrudzien.cursus.core.model.OutboxEvent;
import io.github.damiangrudzien.cursus.core.spi.OutboxEventPublisher;
import jakarta.enterprise.context.ApplicationScoped;

@ApplicationScoped
public class NoopOutboxEventPublisher implements OutboxEventPublisher {

    @Override
    public void publish(OutboxEvent event) {
    }
}
