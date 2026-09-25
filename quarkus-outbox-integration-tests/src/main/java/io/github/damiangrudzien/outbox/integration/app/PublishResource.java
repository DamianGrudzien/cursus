package io.github.damiangrudzien.outbox.integration.app;

import io.github.damiangrudzien.outbox.core.model.OutboxEvent;
import io.github.damiangrudzien.outbox.core.service.OutboxService;
import jakarta.inject.Inject;
import jakarta.transaction.Transactional;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.core.MediaType;

import java.time.Instant;
import java.util.List;
import java.util.Map;

/**
 * The one entry point of this module's application: lets a black-box test — {@code
 * PackagedEndToEndIT}, run against the packaged jar and, with {@code -Dnative}, against the native
 * executable — enqueue outbox events the way a real consumer does (inside its own transaction),
 * without injecting any bean.
 */
@Path("/outbox-it/events")
public class PublishResource {

    /** One event to enqueue; {@code createdAt} is optional (defaults to now). */
    public record EventRequest(String id, String eventType, String aggregateId, String payload, Instant createdAt) {
    }

    @Inject
    OutboxService outboxService;

    /** Enqueues all events in one transaction, in list order. */
    @POST
    @Consumes(MediaType.APPLICATION_JSON)
    @Transactional
    public void publish(List<EventRequest> events) {
        for (EventRequest request : events) {
            outboxService.publish(OutboxEvent.builder()
                    .id(request.id())
                    .eventType(request.eventType())
                    .aggregateType("Order")
                    .aggregateId(request.aggregateId())
                    .payload(request.payload())
                    .headers(Map.of())
                    .createdAt(request.createdAt() != null ? request.createdAt() : Instant.now())
                    .build());
        }
    }
}
