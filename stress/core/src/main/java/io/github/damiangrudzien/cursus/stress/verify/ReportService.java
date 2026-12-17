package io.github.damiangrudzien.cursus.stress.verify;

import io.github.damiangrudzien.cursus.stress.storage.StorageInspector;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Builds the {@link StressReport} from the two independent sides: the storage under test
 * ({@link StorageInspector}: outbox and business data) and the verifier's own database
 * ({@link VerifierStore}: what reached the broker).
 */
@ApplicationScoped
public class ReportService {

    /** A PUBLISHED event not seen by the verifier within this time counts as lost. */
    static final Duration DELIVERY_GRACE = Duration.ofSeconds(30);

    @Inject
    StorageInspector storage;

    @Inject
    VerifierStore verifierStore;

    @Inject
    EventVerifier verifier;

    public StressReport report() {
        Instant now = Instant.now();
        StorageInspector.Snapshot snapshot = storage.snapshot(now);
        StorageInspector.Backlog backlog = snapshot.backlog();
        Delivered delivered = mergeWithVerifier(now.minus(DELIVERY_GRACE));
        VerifierStore.Stats stats = verifierStore.stats();

        Set<String> deadLetters = verifierStore.deadLetterIds();
        long deadWithoutNotification = delivered.deadIds.stream().filter(id -> !deadLetters.contains(id)).count();

        Instant oldest = backlog.oldestUndeliveredCreatedAt();
        double oldestAge = oldest == null ? 0 : Duration.between(oldest, now).toMillis() / 1000.0;
        StressReport.Outbox outbox = new StressReport.Outbox(backlog.rowsByStatus(), oldestAge,
                snapshot.publishedLastMinute() / 60.0, backlog.rowsByStatus().get("DEAD"),
                snapshot.blockedBehindDead(), deadWithoutNotification);

        StressReport.Atomicity atomicity = new StressReport.Atomicity(snapshot.orderMutations(),
                snapshot.orderOutboxRows(), snapshot.inventoryMutations(), snapshot.inventoryOutboxRows(),
                snapshot.mismatches());

        StressReport.Delivery delivery = new StressReport.Delivery(verifier.isEnabled(),
                stats.distinctEventsDelivered(), stats.totalDeliveries(), stats.duplicatedEvents(),
                delivered.publishedButNotDelivered, delivered.publishedButNotDeliveredAfterGrace,
                delivered.deliveredButUnknownToOutbox, delivered.deliveredButDead, stats.orderingViolations());

        // Rows held back behind a DEAD event are waiting for an operator, not for the outbox.
        long undelivered = backlog.rowsByStatus().get("PENDING") + backlog.rowsByStatus().get("PROCESSING")
                + backlog.rowsByStatus().get("FAILED");
        boolean drained = undelivered - snapshot.blockedBehindDead() == 0;
        List<String> failures = new ArrayList<>();
        List<String> warnings = new ArrayList<>();
        evaluate(atomicity, delivery, outbox, drained, failures, warnings);

        return new StressReport(failures.isEmpty() ? "PASS" : "FAIL", failures, warnings, drained,
                outbox, atomicity, delivery, stats.latency());
    }

    private static final class Delivered {
        long publishedButNotDelivered;
        long publishedButNotDeliveredAfterGrace;
        long deliveredButUnknownToOutbox;
        long deliveredButDead;
        final Set<String> deadIds = new HashSet<>();
    }

    // Both sides walked in id order and merged, so no id set of either side is held in memory
    // (a soak run has millions). Not one snapshot across the two databases - the checks that
    // depend on timing tolerate that: "lost" only counts after DELIVERY_GRACE, and the scripts
    // read the final report once the outbox has drained.
    private Delivered mergeWithVerifier(Instant graceCutoff) {
        Delivered result = new Delivered();
        try (VerifierStore.EventIds seen = verifierStore.eventIds()) {
            storage.forEachOutboxEvent(row -> {
                while (seen.peek() != null && seen.peek().compareTo(row.id()) < 0) {
                    result.deliveredButUnknownToOutbox++;
                    seen.advance();
                }
                boolean wasDelivered = row.id().equals(seen.peek());
                if (wasDelivered) {
                    seen.advance();
                }
                switch (row.status()) {
                    case "PUBLISHED" -> {
                        if (!wasDelivered) {
                            result.publishedButNotDelivered++;
                            if (row.publishedAt() != null && row.publishedAt().isBefore(graceCutoff)) {
                                result.publishedButNotDeliveredAfterGrace++;
                            }
                        }
                    }
                    case "DEAD" -> {
                        result.deadIds.add(row.id());
                        if (wasDelivered) {
                            result.deliveredButDead++;
                        }
                    }
                    default -> { }
                }
            });
            while (seen.peek() != null) {
                result.deliveredButUnknownToOutbox++;
                seen.advance();
            }
        }
        return result;
    }

    private static void evaluate(StressReport.Atomicity a, StressReport.Delivery d, StressReport.Outbox o,
                                 boolean drained, List<String> failures, List<String> warnings) {
        if (a.orderMutations() != a.orderOutboxRows()) {
            failures.add("Atomicity broken for orders: " + a.orderMutations() + " business mutations vs "
                    + a.orderOutboxRows() + " outbox rows");
        }
        if (a.inventoryMutations() != a.inventoryOutboxRows()) {
            failures.add("Atomicity broken for inventory: " + a.inventoryMutations() + " business mutations vs "
                    + a.inventoryOutboxRows() + " outbox rows");
        }
        if (!a.mismatches().isEmpty()) {
            failures.add("Atomicity broken per aggregate: " + a.mismatches().size()
                    + " aggregate(s) listed whose eventSeq differs from their outbox events (atomicity.mismatches)");
        }
        if (d.deliveredButUnknownToOutbox() > 0) {
            failures.add(d.deliveredButUnknownToOutbox()
                    + " event(s) reached the broker without a committed outbox row (leaked from a rolled-back transaction?)");
        }
        if (d.publishedButNotDeliveredAfterGrace() > 0) {
            failures.add(d.publishedButNotDeliveredAfterGrace() + " event(s) marked PUBLISHED more than "
                    + DELIVERY_GRACE.toSeconds() + "s ago but never seen on the broker (lost)");
        }
        if (d.orderingViolations() > 0) {
            failures.add(d.orderingViolations() + " per-aggregate ordering violation(s)");
        }
        if (drained && o.deadWithoutNotification() > 0) {
            warnings.add(o.deadWithoutNotification()
                    + " DEAD row(s) without a recorded OutboxDeadEvent (the async notification is best-effort)");
        }
        if (o.blockedBehindDead() > 0) {
            warnings.add(o.blockedBehindDead() + " event(s) held back behind a DEAD event of the same aggregate"
                    + " (requeue it: POST /stress/dead/requeue)");
        }
        if (d.duplicatedEvents() > 0) {
            warnings.add(d.duplicatedEvents() + " event(s) delivered more than once (allowed: at-least-once)");
        }
        if (d.deliveredButDead() > 0) {
            warnings.add(d.deliveredButDead() + " DEAD event(s) were in fact delivered (expected only with ack-loss/latency chaos)");
        }
        if (d.totalDeliveries() == 0) {
            warnings.add("The verifier has not recorded anything - is it enabled on some replica?");
        }
        if (!drained) {
            warnings.add("Outbox not drained yet - delivery numbers are not final");
        }
    }
}
