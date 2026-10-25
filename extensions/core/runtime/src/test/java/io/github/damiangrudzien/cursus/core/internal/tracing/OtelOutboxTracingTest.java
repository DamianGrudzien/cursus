package io.github.damiangrudzien.cursus.core.internal.tracing;

import io.github.damiangrudzien.cursus.core.model.OutboxEvent;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator;
import io.opentelemetry.context.Scope;
import io.opentelemetry.context.propagation.ContextPropagators;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class OtelOutboxTracingTest {

    private InMemorySpanExporter exporter;
    private OpenTelemetrySdk openTelemetry;
    private OtelOutboxTracing tracing;

    @BeforeEach
    void setUp() {
        exporter = InMemorySpanExporter.create();
        openTelemetry = OpenTelemetrySdk.builder()
                .setTracerProvider(SdkTracerProvider.builder().addSpanProcessor(SimpleSpanProcessor.create(exporter)).build())
                .setPropagators(ContextPropagators.create(W3CTraceContextPropagator.getInstance()))
                .build();
        tracing = new OtelOutboxTracing(openTelemetry, "kafka");
    }

    @AfterEach
    void tearDown() {
        openTelemetry.close();
    }

    private static OutboxEvent.Builder event() {
        return OutboxEvent.builder().id("e-1").eventType("OrderCreated").aggregateType("Order")
                .aggregateId("order-1").payload("{}");
    }

    @Test
    void givenNoActiveSpan_whenCapturing_thenTheEventIsUnchanged() {
        OutboxEvent original = event().build();

        assertThat(tracing.capture(original)).isSameAs(original);
    }

    @Test
    void givenAnActiveSpan_whenCapturing_thenItsContextIsStoredInTheHeaders() {
        Span request = openTelemetry.getTracer("test").spanBuilder("request").startSpan();
        OutboxEvent captured;
        try (Scope ignored = request.makeCurrent()) {
            captured = tracing.capture(event().headers(Map.of("correlation-id", "c-1")).build());
        } finally {
            request.end();
        }

        assertThat(captured.getHeaders())
                .containsEntry("correlation-id", "c-1")
                .containsKey("traceparent");
        assertThat(captured.getHeaders().get("traceparent")).contains(request.getSpanContext().getTraceId());
    }

    @Test
    void givenHeadersThatAlreadyCarryAContext_whenCapturing_thenTheyAreKept() {
        String own = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";
        Span request = openTelemetry.getTracer("test").spanBuilder("request").startSpan();
        try (Scope ignored = request.makeCurrent()) {
            OutboxEvent captured = tracing.capture(event().headers(Map.of("traceparent", own)).build());
            assertThat(captured.getHeaders()).containsEntry("traceparent", own);
        } finally {
            request.end();
        }
    }

    @Test
    void whenSending_thenAProducerSpanContinuesTheStoredContextAndTheMessageCarriesIt() {
        String stored = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";
        OutboxEvent fromStorage = event().headers(Map.of("traceparent", stored, "correlation-id", "c-1"))
                .retryCount(2).build();

        OutboxTracing.Send send = tracing.startSend(fromStorage);
        send.end(null);

        SpanData span = exporter.getFinishedSpanItems().get(0);
        assertThat(span.getName()).isEqualTo("send OrderCreated");
        assertThat(span.getKind()).isEqualTo(SpanKind.PRODUCER);
        assertThat(span.getTraceId()).isEqualTo("0af7651916cd43dd8448eb211c80319c");
        assertThat(span.getParentSpanId()).isEqualTo("b7ad6b7169203331");
        assertThat(span.getAttributes().asMap().toString())
                .contains("messaging.system=kafka", "messaging.message.id=e-1", "cursus.attempt=3");
        assertThat(span.getStatus().getStatusCode()).isEqualTo(StatusCode.UNSET);

        assertThat(send.event().getHeaders())
                .containsEntry("correlation-id", "c-1")
                .containsEntry("traceparent", "00-0af7651916cd43dd8448eb211c80319c-" + span.getSpanId() + "-01");
        assertThat(fromStorage.getHeaders()).containsEntry("traceparent", stored);
    }

    @Test
    void givenAFailedSend_whenEnding_thenTheSpanIsAnError() {
        tracing.startSend(event().build()).end(new IllegalStateException("broker down"));

        SpanData span = exporter.getFinishedSpanItems().get(0);
        assertThat(span.getStatus().getStatusCode()).isEqualTo(StatusCode.ERROR);
        assertThat(span.getEvents()).anySatisfy(e -> assertThat(e.getName()).isEqualTo("exception"));
    }
}
