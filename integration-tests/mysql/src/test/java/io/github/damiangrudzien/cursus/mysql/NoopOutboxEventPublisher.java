package io.github.damiangrudzien.cursus.mysql;

import io.github.damiangrudzien.cursus.core.model.OutboxEvent;
import io.github.damiangrudzien.cursus.core.spi.OutboxEventPublisher;
import jakarta.enterprise.context.ApplicationScoped;

/**
 * This module has no publisher module on its classpath, but {@code OutboxProcessor} needs an
 * {@link OutboxEventPublisher} bean to exist. The processor's jobs are disabled here
 * ({@code quarkus.cursus.enabled=false}), so this is never actually called.
 */
@ApplicationScoped
public class NoopOutboxEventPublisher implements OutboxEventPublisher {

    @Override
    public void publish(OutboxEvent event) {
        throw new UnsupportedOperationException("not used by the MySQL repository tests");
    }
}
