package io.github.damiangrudzien.cursus.core.internal.tracing;

import io.github.damiangrudzien.cursus.core.model.OutboxEvent;

/**
 * Trace context across the outbox: {@link #capture} stores the publishing transaction's context in
 * the event's headers, and {@link #startSend} wraps each send attempt in a span that continues it,
 * whose own context the message carries — so a trace runs from the request that published an
 * event through the broker to its consumers.
 * <p>
 * Without {@code quarkus-opentelemetry} (or with {@code quarkus.cursus.tracing.enabled=false}) the
 * {@link #NOOP} implementation is the bean and both are pass-throughs; with it,
 * {@code OtelOutboxTracing} replaces it.
 */
public interface OutboxTracing {

    /** Does nothing: the event goes through unchanged. */
    OutboxTracing NOOP = new NoopOutboxTracing();

    /**
     * At publish time, in the caller's transaction: {@code event} with the current trace context
     * added to its headers ({@code traceparent} and the like), or {@code event} itself if there is
     * no active span or its headers already carry one.
     */
    OutboxEvent capture(OutboxEvent event);

    /**
     * Starts the span of one send attempt of {@code event} (a stored event, payload already
     * decoded), as a child of the context {@link #capture} stored with it.
     *
     * @return the event to hand to the publisher — its headers carry the new span's context
     *         instead of the stored one — and the span to end once the outcome is known
     */
    Send startSend(OutboxEvent event);

    /** One send attempt's span. */
    interface Send {

        /** The event to publish. */
        OutboxEvent event();

        /** Ends the span; {@code failure} is {@code null} on success. */
        void end(Throwable failure);
    }
}
