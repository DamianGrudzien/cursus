package io.github.damiangrudzien.cursus.core.internal.tracing;

import io.github.damiangrudzien.cursus.core.model.OutboxEvent;

import java.util.Map;

/** Copies of an {@link OutboxEvent} with different headers. */
final class OutboxEvents {

    private OutboxEvents() {
    }

    /** {@code event} with {@code headers} instead of its own, every other field unchanged. */
    static OutboxEvent withHeaders(OutboxEvent event, Map<String, String> headers) {
        return OutboxEvent.builder()
                .id(event.getId())
                .eventType(event.getEventType())
                .aggregateType(event.getAggregateType())
                .aggregateId(event.getAggregateId())
                .payload(event.getPayload())
                .headers(headers)
                .createdAt(event.getCreatedAt())
                .publishedAt(event.getPublishedAt())
                .status(event.getStatus())
                .retryCount(event.getRetryCount())
                .lastError(event.getLastError())
                .nextRetryAt(event.getNextRetryAt())
                .build();
    }
}
