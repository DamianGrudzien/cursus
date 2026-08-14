package io.github.quarkusoutbox.core.monitoring;

import io.github.quarkusoutbox.core.model.OutboxEvent;
import lombok.Getter;

import java.time.Instant;

/**
 * CDI event fired by {@link io.github.quarkusoutbox.core.service.OutboxProcessor}
 * whenever an {@link OutboxEvent} is marked as {@code DEAD} (exceeded max retry attempts).
 *
 * <h2>Usage — custom alerting hook</h2>
 * <pre>
 * {@code
 * @ApplicationScoped
 * public class MyDeadEventAlertHandler {
 *
 *     void onDeadEvent(@Observes OutboxDeadEvent deadEvent) {
 *         OutboxEvent event = deadEvent.getOutboxEvent();
 *         // send to PagerDuty, Slack, DLQ, etc.
 *         alertService.send(
 *             "DEAD outbox event: " + event.getEventType() +
 *             " | aggregateId=" + event.getAggregateId() +
 *             " | lastError=" + event.getLastError()
 *         );
 *     }
 * }
 * }
 * </pre>
 *
 * <h2>Async variant</h2>
 * If the handler should not block the polling thread, use {@code @ObservesAsync}:
 * <pre>
 * void onDeadEvent(@ObservesAsync OutboxDeadEvent deadEvent) { ... }
 * </pre>
 */
@Getter
public class OutboxDeadEvent {

    /** The outbox event that reached DEAD status. */
    private final OutboxEvent outboxEvent;

    /** Timestamp when the DEAD transition was detected. */
    private final Instant occurredAt;

    /** Number of publish attempts that were made before giving up. */
    private final int totalAttempts;

    public OutboxDeadEvent(OutboxEvent outboxEvent, int totalAttempts) {
        this.outboxEvent  = outboxEvent;
        this.occurredAt   = Instant.now();
        this.totalAttempts = totalAttempts;
    }

    @Override
    public String toString() {
        return "OutboxDeadEvent{" +
               "eventId="       + outboxEvent.getId() +
               ", eventType="   + outboxEvent.getEventType() +
               ", aggregateId=" + outboxEvent.getAggregateId() +
               ", attempts="    + totalAttempts +
               ", lastError='"  + outboxEvent.getLastError() + '\'' +
               ", occurredAt="  + occurredAt +
               '}';
    }
}
