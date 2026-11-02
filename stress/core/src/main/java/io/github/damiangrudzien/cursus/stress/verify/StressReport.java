package io.github.damiangrudzien.cursus.stress.verify;

import java.util.List;
import java.util.Map;

/**
 * Snapshot of every guarantee the outbox is supposed to give, computed from the storage under test
 * (business data, outbox events) and the verifier's own database (what reached the broker).
 * {@code verdict} is {@code PASS} unless a hard invariant is broken; {@code drained} tells whether
 * the numbers are final yet.
 */
public record StressReport(
        String verdict,
        List<String> failures,
        List<String> warnings,
        boolean drained,
        Outbox outbox,
        Atomicity atomicity,
        Delivery delivery,
        Latency latency) {

    /**
     * @param blockedBehindDead PENDING/FAILED rows of an aggregate that has a DEAD event: held back
     *                          on purpose by {@code quarkus.cursus.ordering.dead-blocks-aggregate=true}
     *                          until the DEAD event is requeued
     * @param deadWithoutNotification DEAD rows for which no {@code OutboxDeadEvent} was recorded
     */
    public record Outbox(Map<String, Long> rowsByStatus, double oldestUndeliveredAgeSeconds,
                         double publishedPerSecondLastMinute, long deadRows, long blockedBehindDead,
                         long deadWithoutNotification) {
    }

    /**
     * Each business mutation writes exactly one outbox event, so the two sums must match.
     *
     * @param mismatches empty when the totals match; otherwise up to 20 aggregates per type whose
     *                   {@code eventSeq} differs from their number of outbox events (an outbox
     *                   event without a business record shows as {@code eventSeq=none}), with the
     *                   event type, status, source instance and creation time of their events in
     *                   order
     */
    public record Atomicity(long orderMutations, long orderOutboxRows,
                            long inventoryMutations, long inventoryOutboxRows,
                            List<String> mismatches) {
    }

    public record Delivery(boolean verifierRunningHere, long distinctEventsDelivered, long totalDeliveries,
                           long duplicatedEvents, long publishedButNotDelivered,
                           long publishedButNotDeliveredAfterGrace, long deliveredButUnknownToOutbox,
                           long deliveredButDead, long orderingViolations) {
    }

    public record Latency(Double p50Ms, Double p95Ms, Double p99Ms, Long maxMs) {
    }
}
