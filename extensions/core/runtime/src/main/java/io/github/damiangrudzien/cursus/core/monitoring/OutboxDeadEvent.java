package io.github.damiangrudzien.cursus.core.monitoring;

import io.github.damiangrudzien.cursus.core.model.OutboxEvent;

import java.time.Instant;

/**
 * CDI event fired when an {@link OutboxEvent} goes {@code DEAD}.
 * <p>
 * It is fired asynchronously, so only {@code @ObservesAsync} methods receive it, not
 * {@code @Observes} ones: observers can do slow I/O without holding up publishing, and a failing
 * observer is only logged. It is a best-effort notification: the event is durably {@code DEAD}
 * whether or not an observer succeeds, or exists.
 *
 * <pre>
 * {@code
 * @ApplicationScoped
 * public class DeadEventAlerts {
 *
 *     void onDeadEvent(@ObservesAsync OutboxDeadEvent deadEvent) {
 *         OutboxEvent event = deadEvent.getOutboxEvent();
 *         alertService.send("DEAD outbox event " + event.getId() + ": " + event.getLastError());
 *     }
 * }
 * }
 * </pre>
 */
public class OutboxDeadEvent {

    private final OutboxEvent outboxEvent;
    private final Instant occurredAt;
    private final int totalAttempts;

    /**
     * @param outboxEvent   the event that went DEAD, already in that state
     * @param totalAttempts publish attempts made before giving up
     */
    public OutboxDeadEvent(OutboxEvent outboxEvent, int totalAttempts) {
        this.outboxEvent = outboxEvent;
        this.occurredAt = Instant.now();
        this.totalAttempts = totalAttempts;
    }

    /**
     * @return the event, already {@code DEAD}, with the retry count and error of its final attempt;
     *         its payload is as stored, encoded if an {@code OutboxPayloadTransformer} is in use
     */
    public OutboxEvent getOutboxEvent() {
        return outboxEvent;
    }

    /**
     * @return when the event went {@code DEAD}
     */
    public Instant getOccurredAt() {
        return occurredAt;
    }

    /**
     * @return number of publish attempts made
     */
    public int getTotalAttempts() {
        return totalAttempts;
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
