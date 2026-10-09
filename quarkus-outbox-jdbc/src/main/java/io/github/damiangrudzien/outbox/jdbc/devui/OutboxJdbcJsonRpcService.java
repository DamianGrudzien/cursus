package io.github.damiangrudzien.outbox.jdbc.devui;

import io.github.damiangrudzien.outbox.core.model.OutboxEvent;
import io.github.damiangrudzien.outbox.core.model.OutboxEventStatus;
import io.github.damiangrudzien.outbox.core.spi.OutboxBacklogStats;
import io.github.damiangrudzien.outbox.jdbc.JdbcOutboxRepository;
import jakarta.inject.Inject;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Backend of the outbox's Dev UI pages (dev mode only — registered by
 * {@code QuarkusJdbcBuildSteps} through a {@code JsonRPCProvidersBuildItem}, never in a prod or
 * native build). Called from the {@code qwc-outbox-*.js} web components over Dev UI's JSON-RPC
 * channel; all methods block on the database, so Dev UI runs them on a worker thread.
 * <p>
 * DEAD and FAILED events are listed without their payload: it may be encrypted (see
 * {@code OutboxPayloadTransformer}) or hold personal data, and triage only needs the identifiers
 * and the last error.
 */
public class OutboxJdbcJsonRpcService {

    @Inject
    JdbcOutboxRepository repository;

    /** The current backlog snapshot, the same numbers as the {@code outbox.backlog.*} gauges. */
    public Map<String, Long> getBacklog() {
        OutboxBacklogStats stats = repository.currentBacklogStats();
        Map<String, Long> backlog = new LinkedHashMap<>();
        backlog.put("pending", stats.pendingCount());
        backlog.put("failed", stats.failedCount());
        backlog.put("dead", stats.deadCount());
        backlog.put("oldestPendingAgeSeconds", stats.oldestPendingAgeSeconds());
        backlog.put("blockedAggregates", stats.blockedAggregates());
        backlog.put("blockedPending", stats.blockedPendingCount());
        return backlog;
    }

    /** Number of DEAD events — the label on the Dev UI card's "DEAD events" page. */
    public String getDeadCount() {
        return String.valueOf(repository.countByStatus(OutboxEventStatus.DEAD));
    }

    /** One page of DEAD events, oldest first, without payloads. */
    public List<Map<String, Object>> getDeadEvents(int offset, int limit) {
        return repository.findDeadEvents(Math.max(0, offset), Math.min(Math.max(1, limit), 500)).stream()
                .map(OutboxJdbcJsonRpcService::summary)
                .toList();
    }

    /**
     * Resets a DEAD event to PENDING with a fresh set of attempts (see
     * {@link JdbcOutboxRepository#requeueDeadEvent(String)}).
     *
     * @return {@code true} if a DEAD event with this id was requeued
     */
    public boolean requeueDeadEvent(String id) {
        return repository.requeueDeadEvent(id);
    }

    /** Number of FAILED events — the label on the Dev UI card's "FAILED events" page. */
    public String getFailedCount() {
        return String.valueOf(repository.countByStatus(OutboxEventStatus.FAILED));
    }

    /**
     * One page of FAILED events, soonest-due first, without payloads. Read-only — unlike
     * {@code OutboxProcessor}'s own retry claim, this never locks or advances a row.
     */
    public List<Map<String, Object>> getFailedEvents(int offset, int limit) {
        return repository.findFailedEventsPage(Math.max(0, offset), Math.min(Math.max(1, limit), 500)).stream()
                .map(OutboxJdbcJsonRpcService::summary)
                .toList();
    }

    private static Map<String, Object> summary(OutboxEvent event) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", event.getId());
        row.put("eventType", event.getEventType());
        row.put("aggregateType", event.getAggregateType());
        row.put("aggregateId", event.getAggregateId());
        row.put("retryCount", event.getRetryCount());
        row.put("createdAt", String.valueOf(event.getCreatedAt()));
        row.put("nextRetryAt", event.getNextRetryAt() != null ? String.valueOf(event.getNextRetryAt()) : null);
        row.put("lastError", event.getLastError());
        return row;
    }
}
