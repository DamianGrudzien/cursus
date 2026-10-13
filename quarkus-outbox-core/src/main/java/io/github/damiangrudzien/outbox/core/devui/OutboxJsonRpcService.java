package io.github.damiangrudzien.outbox.core.devui;

import io.github.damiangrudzien.outbox.core.model.OutboxEvent;
import io.github.damiangrudzien.outbox.core.model.OutboxEventStatus;
import io.github.damiangrudzien.outbox.core.spi.OutboxAdministration;
import io.github.damiangrudzien.outbox.core.spi.OutboxBacklogStats;
import io.github.damiangrudzien.outbox.core.spi.OutboxStatsProvider;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Backend of the outbox's Dev UI pages (dev mode only — registered by
 * {@code QuarkusCoreBuildSteps} through a {@code JsonRPCProvidersBuildItem}, never in a prod or
 * native build). Called from the {@code qwc-outbox-*.js} web components over Dev UI's JSON-RPC
 * channel; all methods block on the storage, so Dev UI runs them on a worker thread.
 * <p>
 * Storage-agnostic: everything goes through {@link OutboxAdministration} (and, for the backlog
 * extras, the optional {@link OutboxStatsProvider}), so the card works with any storage module
 * that implements them — both built-in ones do.
 * <p>
 * DEAD and FAILED events are listed without their payload: it may be encrypted (see
 * {@code OutboxPayloadTransformer}) or hold personal data, and triage only needs the identifiers
 * and the last error.
 */
public class OutboxJsonRpcService {

    // The pages ask for 200; anything above this is capped rather than loading a huge page.
    private static final int MAX_PAGE_SIZE = 500;

    @Inject
    Instance<OutboxAdministration> administration;

    @Inject
    Instance<OutboxStatsProvider> statsProvider;

    /**
     * The current backlog snapshot, the same numbers as the {@code outbox.backlog.*} gauges. Without
     * an {@link OutboxStatsProvider}, the counts come from {@link OutboxAdministration} and the
     * oldest-age and blocked numbers are {@code null} (shown as "n/a").
     */
    public Map<String, Long> getBacklog() {
        Map<String, Long> backlog = new LinkedHashMap<>();
        if (statsProvider.isResolvable()) {
            OutboxBacklogStats stats = statsProvider.get().currentBacklogStats();
            backlog.put("pending", stats.pendingCount());
            backlog.put("failed", stats.failedCount());
            backlog.put("dead", stats.deadCount());
            backlog.put("oldestPendingAgeSeconds", stats.oldestPendingAgeSeconds());
            backlog.put("blockedAggregates", stats.blockedAggregates());
            backlog.put("blockedPending", stats.blockedPendingCount());
        } else {
            OutboxAdministration admin = administration();
            backlog.put("pending", admin.countByStatus(OutboxEventStatus.PENDING));
            backlog.put("failed", admin.countByStatus(OutboxEventStatus.FAILED));
            backlog.put("dead", admin.countByStatus(OutboxEventStatus.DEAD));
            backlog.put("oldestPendingAgeSeconds", null);
            backlog.put("blockedAggregates", null);
            backlog.put("blockedPending", null);
        }
        return backlog;
    }

    /** Number of DEAD events — the label on the Dev UI card's "DEAD events" page. */
    public String getDeadCount() {
        return String.valueOf(administration().countByStatus(OutboxEventStatus.DEAD));
    }

    /** One page of DEAD events, oldest first, without payloads. */
    public List<Map<String, Object>> getDeadEvents(int offset, int limit) {
        return page(OutboxEventStatus.DEAD, offset, limit);
    }

    /**
     * Resets a DEAD event to PENDING with a fresh set of attempts (see
     * {@link OutboxAdministration#requeueDeadEvent(String)}).
     *
     * @return {@code true} if a DEAD event with this id was requeued
     */
    public boolean requeueDeadEvent(String id) {
        return administration().requeueDeadEvent(id);
    }

    /** Number of FAILED events — the label on the Dev UI card's "FAILED events" page. */
    public String getFailedCount() {
        return String.valueOf(administration().countByStatus(OutboxEventStatus.FAILED));
    }

    /**
     * One page of FAILED events, soonest-due first, without payloads. Read-only — unlike
     * {@code OutboxProcessor}'s own retry claim, this never locks or advances an event.
     */
    public List<Map<String, Object>> getFailedEvents(int offset, int limit) {
        return page(OutboxEventStatus.FAILED, offset, limit);
    }

    private List<Map<String, Object>> page(OutboxEventStatus status, int offset, int limit) {
        return administration().findByStatus(status, Math.max(0, offset), Math.min(Math.max(1, limit), MAX_PAGE_SIZE))
                .stream()
                .map(OutboxJsonRpcService::summary)
                .toList();
    }

    private OutboxAdministration administration() {
        if (!administration.isResolvable()) {
            throw new IllegalStateException("The configured OutboxRepository does not implement OutboxAdministration, "
                    + "so the outbox Dev UI pages have nothing to read from.");
        }
        return administration.get();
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
