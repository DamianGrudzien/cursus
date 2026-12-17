package io.github.damiangrudzien.cursus.stress.storage;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

/**
 * The storage side of the stress report, implemented once per storage: what the checks read from
 * the database under test (outbox events and the {@link io.github.damiangrudzien.cursus.stress.shop.ShopStore}'s
 * business data). The verifier's side lives in its own database, see
 * {@code verify.VerifierStore}.
 */
public interface StorageInspector {

    /** Outbox events per status (every status present, 0 if none) and the oldest undelivered one. */
    Backlog backlog();

    /**
     * Everything the report reads from the storage except the per-event listing, from one
     * consistent snapshot: with separate reads, a business transaction committing between the
     * business-side and the outbox-side count shows up as an atomicity mismatch that isn't one.
     *
     * @param now the report's clock, for "published in the last minute"
     */
    Snapshot snapshot(Instant now);

    /**
     * Every outbox event, ordered by id in binary order (what {@link String#compareTo} gives for
     * ASCII ids) - the verifier's events are walked in the same order and merged with these, so
     * the delivery checks need no id set in memory.
     */
    void forEachOutboxEvent(Consumer<OutboxRow> action);

    /** Deletes all outbox and business data (the verifier resets its own). */
    void reset();

    /**
     * @param oldestUndeliveredCreatedAt creation time of the oldest PENDING/PROCESSING/FAILED event,
     *                                   {@code null} if there is none
     */
    record Backlog(Map<String, Long> rowsByStatus, Instant oldestUndeliveredCreatedAt) {
    }

    /**
     * @param blockedBehindDead  PENDING/FAILED events of an aggregate that has a DEAD event
     * @param orderMutations     sum of {@code eventSeq} over all orders
     * @param orderOutboxRows    outbox events of aggregate type {@code Order}
     * @param mismatches         up to 20 aggregates per type whose {@code eventSeq} differs from their
     *                           number of outbox events, with what is known about those events -
     *                           compared per aggregate, since a missing event on one aggregate and a
     *                           phantom one on another leave the totals equal
     */
    record Snapshot(Backlog backlog, long publishedLastMinute, long blockedBehindDead,
                    long orderMutations, long orderOutboxRows,
                    long inventoryMutations, long inventoryOutboxRows,
                    List<String> mismatches) {
    }

    record OutboxRow(String id, String status, Instant publishedAt) {
    }

    /** The statuses every {@link Backlog#rowsByStatus()} contains, in report order. */
    List<String> STATUSES = List.of("PENDING", "PROCESSING", "FAILED", "PUBLISHED", "DEAD");
}
