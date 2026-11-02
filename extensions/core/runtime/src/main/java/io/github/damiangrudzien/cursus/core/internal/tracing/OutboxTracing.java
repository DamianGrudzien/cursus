package io.github.damiangrudzien.cursus.core.internal.tracing;

import io.github.damiangrudzien.cursus.core.model.OutboxEvent;

/**
 * Trace context across the outbox, so that a trace runs from the request publishing an event
 * through the broker to its consumers.
 */
public interface OutboxTracing {

    OutboxTracing NOOP = new NoopOutboxTracing();

    /**
     * Called in {@code publish()}.
     *
     * @return {@code event} with the current trace context in its headers, or {@code event} itself
     *         if there is no active span or its headers already carry a context
     */
    OutboxEvent capture(OutboxEvent event);

    /**
     * Starts the span of one send attempt, as a child of the context stored with the event.
     *
     * @return the event to publish, carrying the span's context, and the span to end
     */
    Send startSend(OutboxEvent event);

    /** One send attempt's span. */
    interface Send {

        OutboxEvent event();

        /** Ends the span; {@code failure} is {@code null} on success. */
        void end(Throwable failure);
    }
}
