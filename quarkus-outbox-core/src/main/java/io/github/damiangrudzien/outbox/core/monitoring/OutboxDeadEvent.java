package io.github.damiangrudzien.outbox.core.monitoring;

import io.github.damiangrudzien.outbox.core.model.OutboxEvent;

import java.time.Instant;

/**
 * CDI event fired by {@code OutboxProcessor}
 * whenever an {@link OutboxEvent} is marked as {@code DEAD} (exceeded {@code
 * quarkus.outbox.retry.max-attempts}).
 * <p>
 * Fired via {@code Event.fireAsync()}, not {@code fire()} — plain {@code @Observes} handlers do
 * <b>not</b> receive it; only {@code @ObservesAsync} handlers do. This is deliberate: it lets
 * observers do slow I/O (webhooks, paging systems) without blocking the polling thread that
 * finalized the event, and running on a separate thread also means an exception thrown by an
 * observer cannot roll back the transaction that already persisted the {@code DEAD} status.
 * Observer failures are only logged by the caller, never propagated back to the processor.
 * <p>
 * This is a best-effort, in-JVM notification layered on top of the persisted {@code DEAD}
 * status — it is not itself the source of truth. An event is durably DEAD in the database
 * regardless of whether any observer of this event succeeds, fails, or exists at all (e.g. no
 * CDI observer means this event is fired into the void).
 *
 * <h2>Usage — custom alerting hook</h2>
 * <pre>
 * {@code
 * @ApplicationScoped
 * public class MyDeadEventAlertHandler {
 *
 *     void onDeadEvent(@ObservesAsync OutboxDeadEvent deadEvent) {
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
     * @return the event as it was at the moment it was marked DEAD — already
     *         {@code status = DEAD}, with {@code retryCount}/{@code lastError} reflecting the final
     *         failed attempt
     */
    public OutboxEvent getOutboxEvent() {
        return outboxEvent;
    }

    /**
     * @return when this notification was created, i.e. when {@code OutboxProcessor} detected the
     *         DEAD transition — not when the underlying event was created or first failed
     */
    public Instant getOccurredAt() {
        return occurredAt;
    }

    /**
     * @return total number of publish attempts made before giving up, i.e.
     *         {@link OutboxEvent#getRetryCount()} at the moment of the DEAD transition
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
