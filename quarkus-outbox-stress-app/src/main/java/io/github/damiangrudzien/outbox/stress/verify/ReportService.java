package io.github.damiangrudzien.outbox.stress.verify;

import io.agroal.api.AgroalDataSource;
import io.github.damiangrudzien.outbox.stress.shop.InventoryService;
import io.github.damiangrudzien.outbox.stress.shop.OrderService;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

@ApplicationScoped
public class ReportService {

    /** A PUBLISHED event not seen by the verifier within this time counts as lost. */
    static final Duration DELIVERY_GRACE = Duration.ofSeconds(30);

    @Inject
    AgroalDataSource dataSource;

    @Inject
    EventVerifier verifier;

    public StressReport report() {
        try (Connection c = dataSource.getConnection()) {
            Map<String, Long> byStatus = new LinkedHashMap<>();
            for (String status : List.of("PENDING", "PROCESSING", "FAILED", "PUBLISHED", "DEAD")) {
                byStatus.put(status, 0L);
            }
            try (Statement s = c.createStatement();
                 ResultSet rs = s.executeQuery("SELECT status, count(*) FROM outbox_events GROUP BY status")) {
                while (rs.next()) {
                    byStatus.put(rs.getString(1), rs.getLong(2));
                }
            }
            Instant now = Instant.now();
            Timestamp oldest = timestamp(c,
                    "SELECT min(created_at) FROM outbox_events WHERE status IN ('PENDING', 'PROCESSING', 'FAILED')");
            double oldestAge = oldest == null ? 0 : Duration.between(oldest.toInstant(), now).toMillis() / 1000.0;
            long publishedLastMinute = count(c,
                    "SELECT count(*) FROM outbox_events WHERE status = 'PUBLISHED' AND published_at > ?",
                    Timestamp.from(now.minusSeconds(60)));
            long blockedBehindDead = count(c, """
                    SELECT count(*) FROM outbox_events o
                    WHERE o.status IN ('PENDING', 'FAILED')
                      AND EXISTS (SELECT 1 FROM outbox_events d
                                  WHERE d.aggregate_id = o.aggregate_id AND d.aggregate_type = o.aggregate_type
                                    AND d.status = 'DEAD')
                    """);
            long deadWithoutNotification = count(c, """
                    SELECT count(*) FROM outbox_events o
                    WHERE o.status = 'DEAD' AND NOT EXISTS (SELECT 1 FROM dead_letter d WHERE d.event_id = o.id)
                    """);

            StressReport.Outbox outbox = new StressReport.Outbox(byStatus, oldestAge, publishedLastMinute / 60.0,
                    byStatus.get("DEAD"), blockedBehindDead, deadWithoutNotification);

            StressReport.Atomicity atomicity = new StressReport.Atomicity(
                    count(c, "SELECT coalesce(sum(event_seq), 0) FROM shop_order"),
                    count(c, "SELECT count(*) FROM outbox_events WHERE aggregate_type = ?", OrderService.AGGREGATE_TYPE),
                    count(c, "SELECT coalesce(sum(event_seq), 0) FROM inventory_item"),
                    count(c, "SELECT count(*) FROM outbox_events WHERE aggregate_type = ?", InventoryService.AGGREGATE_TYPE));

            StressReport.Delivery delivery = new StressReport.Delivery(
                    verifier.isEnabled(),
                    count(c, "SELECT count(*) FROM verifier_event"),
                    count(c, "SELECT count(*) FROM verifier_delivery"),
                    count(c, "SELECT count(*) FROM verifier_event WHERE delivery_count > 1"),
                    count(c, """
                            SELECT count(*) FROM outbox_events o
                            WHERE o.status = 'PUBLISHED'
                              AND NOT EXISTS (SELECT 1 FROM verifier_event v WHERE v.event_id = o.id)
                            """),
                    count(c, """
                            SELECT count(*) FROM outbox_events o
                            WHERE o.status = 'PUBLISHED' AND o.published_at < ?
                              AND NOT EXISTS (SELECT 1 FROM verifier_event v WHERE v.event_id = o.id)
                            """, Timestamp.from(now.minus(DELIVERY_GRACE))),
                    count(c, """
                            SELECT count(*) FROM verifier_event v
                            WHERE NOT EXISTS (SELECT 1 FROM outbox_events o WHERE o.id = v.event_id)
                            """),
                    count(c, """
                            SELECT count(*) FROM verifier_event v
                            JOIN outbox_events o ON o.id = v.event_id WHERE o.status = 'DEAD'
                            """),
                    count(c, "SELECT count(*) FROM verifier_ordering_violation"));

            StressReport.Latency latency = latency(c);

            // Rows held back behind a DEAD event are waiting for an operator, not for the outbox.
            boolean drained = byStatus.get("PENDING") + byStatus.get("PROCESSING") + byStatus.get("FAILED")
                    - blockedBehindDead == 0;
            List<String> failures = new ArrayList<>();
            List<String> warnings = new ArrayList<>();
            evaluate(atomicity, delivery, outbox, drained, failures, warnings);

            return new StressReport(failures.isEmpty() ? "PASS" : "FAIL", failures, warnings, drained,
                    outbox, atomicity, delivery, latency);
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot build stress report", e);
        }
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
        if (d.deliveredButUnknownToOutbox() > 0) {
            failures.add(d.deliveredButUnknownToOutbox()
                    + " event(s) reached Kafka without a committed outbox row (leaked from a rolled-back transaction?)");
        }
        if (d.publishedButNotDeliveredAfterGrace() > 0) {
            failures.add(d.publishedButNotDeliveredAfterGrace() + " event(s) marked PUBLISHED more than "
                    + DELIVERY_GRACE.toSeconds() + "s ago but never seen on Kafka (lost)");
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

    private static StressReport.Latency latency(Connection c) throws SQLException {
        try (Statement s = c.createStatement();
             ResultSet rs = s.executeQuery("""
                     SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY e2e_latency_ms),
                            percentile_cont(0.95) WITHIN GROUP (ORDER BY e2e_latency_ms),
                            percentile_cont(0.99) WITHIN GROUP (ORDER BY e2e_latency_ms),
                            max(e2e_latency_ms)
                     FROM verifier_event
                     """)) {
            rs.next();
            return new StressReport.Latency((Double) rs.getObject(1), (Double) rs.getObject(2),
                    (Double) rs.getObject(3), (Long) rs.getObject(4));
        }
    }

    private static long count(Connection c, String sql, Object... params) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement(sql)) {
            for (int i = 0; i < params.length; i++) {
                ps.setObject(i + 1, params[i]);
            }
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getLong(1);
            }
        }
    }

    private static Timestamp timestamp(Connection c, String sql) throws SQLException {
        try (Statement s = c.createStatement(); ResultSet rs = s.executeQuery(sql)) {
            rs.next();
            return rs.getTimestamp(1);
        }
    }
}
