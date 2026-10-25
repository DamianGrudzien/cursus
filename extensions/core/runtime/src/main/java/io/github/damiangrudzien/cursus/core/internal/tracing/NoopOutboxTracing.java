package io.github.damiangrudzien.cursus.core.internal.tracing;

import io.github.damiangrudzien.cursus.core.model.OutboxEvent;
import io.quarkus.arc.DefaultBean;
import jakarta.inject.Singleton;

/** The {@link OutboxTracing} bean unless {@code OtelOutboxTracing} is registered: pass-through. */
@Singleton
@DefaultBean
public class NoopOutboxTracing implements OutboxTracing {

    @Override
    public OutboxEvent capture(OutboxEvent event) {
        return event;
    }

    @Override
    public Send startSend(OutboxEvent event) {
        return new Send() {
            @Override
            public OutboxEvent event() {
                return event;
            }

            @Override
            public void end(Throwable failure) {
            }
        };
    }
}
