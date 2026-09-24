package io.github.damiangrudzien.outbox.stress.verify;

import io.agroal.api.AgroalDataSource;
import io.quarkus.narayana.jta.QuarkusTransaction;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;

/**
 * Persists what the verifier received, one transaction per polled batch, and detects
 * duplicates and per-aggregate ordering violations on the way in.
 */
@ApplicationScoped
public class VerifierStore {

    private static final String INSERT_DELIVERY_SQL = """
            INSERT INTO verifier_delivery (topic, partition, record_offset, event_id)
            VALUES (?, ?, ?, ?)
            ON CONFLICT DO NOTHING
            """;

    // xmax = 0 only for a freshly inserted row, so this tells a first delivery apart from a
    // duplicate in a single round trip.
    private static final String UPSERT_EVENT_SQL = """
            INSERT INTO verifier_event (event_id, aggregate_type, aggregate_id, seq, delivery_count,
                                        e2e_latency_ms, first_received_at)
            VALUES (?, ?, ?, ?, 1, ?, ?)
            ON CONFLICT (event_id) DO UPDATE SET delivery_count = verifier_event.delivery_count + 1
            RETURNING (xmax = 0)
            """;

    private static final String SELECT_PROGRESS_SQL = """
            SELECT last_seq FROM verifier_aggregate_progress WHERE aggregate_type = ? AND aggregate_id = ?
            """;

    private static final String UPSERT_PROGRESS_SQL = """
            INSERT INTO verifier_aggregate_progress (aggregate_type, aggregate_id, last_seq)
            VALUES (?, ?, ?)
            ON CONFLICT (aggregate_type, aggregate_id)
                DO UPDATE SET last_seq = GREATEST(verifier_aggregate_progress.last_seq, EXCLUDED.last_seq)
            """;

    private static final String INSERT_VIOLATION_SQL = """
            INSERT INTO verifier_ordering_violation (event_id, aggregate_type, aggregate_id, seq, previous_seq, detected_at)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT DO NOTHING
            """;

    public record BatchResult(int firstDeliveries, int duplicates, int orderingViolations) {
    }

    @Inject
    AgroalDataSource dataSource;

    public BatchResult store(List<ReceivedEvent> batch) {
        return QuarkusTransaction.requiringNew().call(() -> storeInTransaction(batch));
    }

    private BatchResult storeInTransaction(List<ReceivedEvent> batch) throws SQLException {
        int first = 0;
        int duplicates = 0;
        int violations = 0;
        Timestamp now = Timestamp.from(Instant.now());

        try (Connection connection = dataSource.getConnection();
             PreparedStatement delivery = connection.prepareStatement(INSERT_DELIVERY_SQL);
             PreparedStatement event = connection.prepareStatement(UPSERT_EVENT_SQL);
             PreparedStatement progress = connection.prepareStatement(SELECT_PROGRESS_SQL);
             PreparedStatement upsertProgress = connection.prepareStatement(UPSERT_PROGRESS_SQL);
             PreparedStatement violation = connection.prepareStatement(INSERT_VIOLATION_SQL)) {

            for (ReceivedEvent received : batch) {
                delivery.setString(1, received.topic());
                delivery.setInt(2, received.partition());
                delivery.setLong(3, received.offset());
                delivery.setString(4, received.eventId());
                if (delivery.executeUpdate() == 0) {
                    continue; // the verifier itself re-read this record (restart before commit)
                }

                event.setString(1, received.eventId());
                event.setString(2, received.aggregateType());
                event.setString(3, received.aggregateId());
                event.setLong(4, received.seq());
                event.setLong(5, Math.max(0, System.currentTimeMillis() - received.createdAtMs()));
                event.setTimestamp(6, now);
                boolean firstDelivery;
                try (ResultSet rs = event.executeQuery()) {
                    rs.next();
                    firstDelivery = rs.getBoolean(1);
                }
                if (!firstDelivery) {
                    duplicates++;
                    continue; // a redelivery of an older event is expected, not an ordering bug
                }
                first++;

                progress.setString(1, received.aggregateType());
                progress.setString(2, received.aggregateId());
                try (ResultSet rs = progress.executeQuery()) {
                    if (rs.next() && received.seq() <= rs.getLong(1)) {
                        violations++;
                        violation.setString(1, received.eventId());
                        violation.setString(2, received.aggregateType());
                        violation.setString(3, received.aggregateId());
                        violation.setLong(4, received.seq());
                        violation.setLong(5, rs.getLong(1));
                        violation.setTimestamp(6, now);
                        violation.executeUpdate();
                    }
                }
                upsertProgress.setString(1, received.aggregateType());
                upsertProgress.setString(2, received.aggregateId());
                upsertProgress.setLong(3, received.seq());
                upsertProgress.executeUpdate();
            }
        }
        return new BatchResult(first, duplicates, violations);
    }
}
