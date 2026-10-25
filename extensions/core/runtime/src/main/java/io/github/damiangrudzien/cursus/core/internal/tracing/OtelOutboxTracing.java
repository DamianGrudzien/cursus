package io.github.damiangrudzien.cursus.core.internal.tracing;

import io.github.damiangrudzien.cursus.core.config.OutboxBuildTimeConfig;
import io.github.damiangrudzien.cursus.core.model.OutboxEvent;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.propagation.TextMapGetter;
import io.opentelemetry.context.propagation.TextMapPropagator;
import jakarta.inject.Inject;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * {@link OutboxTracing} with OpenTelemetry: registered by {@code QuarkusCoreBuildSteps} when the
 * application has {@code quarkus-opentelemetry} (tracer capability) and
 * {@code quarkus.cursus.tracing.enabled} is on. The context travels in the headers through the
 * application's configured propagator (W3C {@code traceparent}/{@code tracestate}, and
 * {@code baggage}, by default).
 * <p>
 * A send is a {@link SpanKind#PRODUCER} span named {@code send <eventType>}, following the
 * OpenTelemetry messaging conventions ({@code messaging.system} is the publisher type,
 * {@code messaging.message.id} the event id), with the outbox's own attributes ({@code cursus.*}).
 * An event stored without a context starts a new trace at its send.
 * <p>
 * No bean-defining annotation on purpose: {@code cursus-core} is a bean archive, and an annotated
 * class would become a bean in applications without the OpenTelemetry API.
 */
public class OtelOutboxTracing implements OutboxTracing {

    static final String INSTRUMENTATION_NAME = "io.github.damiangrudzien.cursus";

    private static final TextMapGetter<Map<String, String>> HEADERS = new TextMapGetter<>() {
        @Override
        public Iterable<String> keys(Map<String, String> headers) {
            return headers.keySet();
        }

        @Override
        public String get(Map<String, String> headers, String key) {
            return headers == null ? null : headers.get(key);
        }
    };

    private final Tracer tracer;
    private final TextMapPropagator propagator;
    private final String messagingSystem;

    @Inject
    OtelOutboxTracing(OpenTelemetry openTelemetry, OutboxBuildTimeConfig buildTimeConfig) {
        this(openTelemetry, buildTimeConfig.publisher().type());
    }

    // For the tests.
    OtelOutboxTracing(OpenTelemetry openTelemetry, String messagingSystem) {
        this.tracer = openTelemetry.getTracer(INSTRUMENTATION_NAME);
        this.propagator = openTelemetry.getPropagators().getTextMapPropagator();
        this.messagingSystem = messagingSystem;
    }

    @Override
    public OutboxEvent capture(OutboxEvent event) {
        Context current = Context.current();
        if (!Span.fromContext(current).getSpanContext().isValid()
                || propagator.fields().stream().anyMatch(event.getHeaders()::containsKey)) {
            return event;
        }
        Map<String, String> headers = new LinkedHashMap<>(event.getHeaders());
        propagator.inject(current, headers, Map::put);
        return OutboxEvents.withHeaders(event, headers);
    }

    @Override
    public Send startSend(OutboxEvent event) {
        Context parent = propagator.extract(Context.root(), event.getHeaders(), HEADERS);
        Span span = tracer.spanBuilder("send " + event.getEventType())
                .setParent(parent)
                .setSpanKind(SpanKind.PRODUCER)
                .setAttribute("messaging.system", messagingSystem)
                .setAttribute("messaging.operation.type", "send")
                .setAttribute("messaging.operation.name", "send")
                .setAttribute("messaging.message.id", event.getId())
                .setAttribute("cursus.event.type", event.getEventType())
                .setAttribute("cursus.aggregate.type", event.getAggregateType())
                .setAttribute("cursus.aggregate.id", event.getAggregateId())
                .setAttribute("cursus.attempt", event.getRetryCount() + 1L)
                .startSpan();

        Map<String, String> headers = new LinkedHashMap<>(event.getHeaders());
        propagator.fields().forEach(headers::remove);
        propagator.inject(parent.with(span), headers, Map::put);
        OutboxEvent toSend = OutboxEvents.withHeaders(event, headers);

        return new Send() {
            @Override
            public OutboxEvent event() {
                return toSend;
            }

            @Override
            public void end(Throwable failure) {
                if (failure != null) {
                    span.recordException(failure);
                    span.setStatus(StatusCode.ERROR,
                            failure.getMessage() != null ? failure.getMessage() : failure.getClass().getName());
                }
                span.end();
            }
        };
    }
}
