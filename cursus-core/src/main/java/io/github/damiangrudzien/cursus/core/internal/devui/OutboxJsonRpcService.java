package io.github.damiangrudzien.cursus.core.internal.devui;

import io.github.damiangrudzien.cursus.core.model.OutboxEvent;
import io.github.damiangrudzien.cursus.core.model.OutboxEventStatus;
import io.github.damiangrudzien.cursus.core.spi.OutboxAdministration;
import io.github.damiangrudzien.cursus.core.spi.OutboxBacklogStats;
import io.github.damiangrudzien.cursus.core.spi.OutboxStatsProvider;
import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.infrastructure.Infrastructure;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;

import java.time.Duration;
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

    // How often the card's FAILED/DEAD labels re-count while Dev UI is open.
    private static final Duration LABEL_REFRESH = Duration.ofSeconds(2);

    @Inject
    Instance<OutboxAdministration> administration;

    @Inject
    Instance<OutboxStatsProvider> statsProvider;

    /**
     * The current backlog snapshot, the same numbers as the {@code cursus.backlog.*} gauges. Without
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

    /** Current number of DEAD events. */
    public String getDeadCount() {
        return String.valueOf(administration().countByStatus(OutboxEventStatus.DEAD));
    }

    /**
     * The live label of the card's "DEAD events" page: the DEAD count, re-read every
     * {@link #LABEL_REFRESH} and pushed only when it changes — a one-off label would keep showing
     * the old number after a requeue or after new events go DEAD.
     */
    public Multi<String> streamDeadCount() {
        return liveCount(OutboxEventStatus.DEAD);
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

    /** Current number of FAILED events. */
    public String getFailedCount() {
        return String.valueOf(administration().countByStatus(OutboxEventStatus.FAILED));
    }

    /** The live label of the card's "FAILED events" page, like {@link #streamDeadCount()}. */
    public Multi<String> streamFailedCount() {
        return liveCount(OutboxEventStatus.FAILED);
    }

    /**
     * One page of FAILED events, soonest-due first, without payloads. Read-only — unlike
     * {@code OutboxProcessor}'s own retry claim, this never locks or advances an event.
     */
    public List<Map<String, Object>> getFailedEvents(int offset, int limit) {
        return page(OutboxEventStatus.FAILED, offset, limit);
    }

    // One count right away, then one per LABEL_REFRESH. Counting blocks on the storage, so it runs
    // on a worker thread, not on the ticker's.
    private Multi<String> liveCount(OutboxEventStatus status) {
        return Multi.createBy().concatenating()
                .streams(Multi.createFrom().item(0L), Multi.createFrom().ticks().every(LABEL_REFRESH))
                .emitOn(Infrastructure.getDefaultWorkerPool())
                .map(tick -> String.valueOf(administration().countByStatus(status)))
                .skip().repetitions();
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
