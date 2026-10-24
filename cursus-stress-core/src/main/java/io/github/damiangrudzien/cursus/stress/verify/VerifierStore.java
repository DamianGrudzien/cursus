package io.github.damiangrudzien.cursus.stress.verify;

import io.agroal.api.AgroalDataSource;
import io.github.damiangrudzien.cursus.core.model.OutboxEvent;
import io.quarkus.agroal.DataSource;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * The verifier's own database (datasource {@code verifier}, PostgreSQL, plain JDBC transactions),
 * separate from the storage under test: persists what the verifier received, one transaction per
 * polled batch, detecting duplicates and per-aggregate ordering violations on the way in; records
 * dead letters; and serves the verifier's side of the report.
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

    private static final String INSERT_DEAD_LETTER_SQL = """
            INSERT INTO dead_letter (event_id, event_type, aggregate_type, aggregate_id, attempts,
                                     last_error, recorded_at, recorded_by)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (event_id) DO NOTHING
            """;

    public record BatchResult(int firstDeliveries, int duplicates, int orderingViolations) {
    }

    /** The verifier's numbers of the report. */
    public record Stats(long distinctEventsDelivered, long totalDeliveries, long duplicatedEvents,
                        long orderingViolations, StressReport.Latency latency) {
    }

    @Inject
    @DataSource("verifier")
    AgroalDataSource dataSource;

    public BatchResult store(List<ReceivedEvent> batch) {
        return inTransaction(connection -> storeBatch(connection, batch));
    }

    private BatchResult storeBatch(Connection connection, List<ReceivedEvent> batch) throws SQLException {
        int first = 0;
        int duplicates = 0;
        int violations = 0;
        Timestamp now = Timestamp.from(Instant.now());

        try (PreparedStatement delivery = connection.prepareStatement(INSERT_DELIVERY_SQL);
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

    public void recordDeadLetter(OutboxEvent event, int attempts, String instanceId) {
        inTransaction(connection -> {
            try (PreparedStatement ps = connection.prepareStatement(INSERT_DEAD_LETTER_SQL)) {
                ps.setString(1, event.getId());
                ps.setString(2, event.getEventType());
                ps.setString(3, event.getAggregateType());
                ps.setString(4, event.getAggregateId());
                ps.setInt(5, attempts);
                ps.setString(6, event.getLastError());
                ps.setTimestamp(7, Timestamp.from(Instant.now()));
                ps.setString(8, instanceId);
                return ps.executeUpdate();
            }
        });
    }

    public Set<String> deadLetterIds() {
        return inTransaction(connection -> {
            Set<String> ids = new HashSet<>();
            try (Statement s = connection.createStatement();
                 ResultSet rs = s.executeQuery("SELECT event_id FROM dead_letter")) {
                while (rs.next()) {
                    ids.add(rs.getString(1));
                }
            }
            return ids;
        });
    }

    public Stats stats() {
        return inTransaction(connection -> {
            try (Statement s = connection.createStatement();
                 ResultSet rs = s.executeQuery("""
                         SELECT count(*), coalesce(sum(delivery_count), 0),
                                count(*) FILTER (WHERE delivery_count > 1),
                                (SELECT count(*) FROM verifier_ordering_violation),
                                percentile_cont(0.5) WITHIN GROUP (ORDER BY e2e_latency_ms),
                                percentile_cont(0.95) WITHIN GROUP (ORDER BY e2e_latency_ms),
                                percentile_cont(0.99) WITHIN GROUP (ORDER BY e2e_latency_ms),
                                max(e2e_latency_ms)
                         FROM verifier_event
                         """)) {
                rs.next();
                return new Stats(rs.getLong(1), rs.getLong(2), rs.getLong(3), rs.getLong(4),
                        new StressReport.Latency((Double) rs.getObject(5), (Double) rs.getObject(6),
                                (Double) rs.getObject(7), (Long) rs.getObject(8)));
            }
        });
    }

    /**
     * Walks the ids of every event the verifier has seen, in binary order (the column is
     * {@code COLLATE "C"}), through a server-side cursor - see {@link EventIds}.
     */
    public EventIds eventIds() {
        try {
            return new EventIds(dataSource.getConnection());
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot read verifier events", e);
        }
    }

    /** A forward-only cursor over the verifier's event ids, for the report's merge with the outbox. */
    public static final class EventIds implements AutoCloseable {

        private final Connection connection;
        private final Statement statement;
        private final ResultSet rows;
        private String current;

        EventIds(Connection connection) throws SQLException {
            this.connection = connection;
            connection.setAutoCommit(false); // the PostgreSQL driver only streams inside a transaction
            this.statement = connection.createStatement();
            statement.setFetchSize(5000);
            this.rows = statement.executeQuery("SELECT event_id FROM verifier_event ORDER BY event_id");
            advance();
        }

        /** The current id, {@code null} once exhausted. */
        public String peek() {
            return current;
        }

        public void advance() {
            try {
                current = rows.next() ? rows.getString(1) : null;
            } catch (SQLException e) {
                throw new IllegalStateException("Cannot read verifier events", e);
            }
        }

        @Override
        public void close() {
            try (connection; statement; rows) {
                connection.rollback();
                connection.setAutoCommit(true);
            } catch (SQLException e) {
                throw new IllegalStateException("Cannot close the verifier event cursor", e);
            }
        }
    }

    public void reset() {
        inTransaction(connection -> {
            try (Statement s = connection.createStatement()) {
                s.execute("""
                        TRUNCATE verifier_delivery, verifier_event, verifier_aggregate_progress,
                                 verifier_ordering_violation, dead_letter
                        """);
            }
            return null;
        });
    }

    @FunctionalInterface
    private interface Work<T> {
        T run(Connection connection) throws SQLException;
    }

    private <T> T inTransaction(Work<T> work) {
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            try {
                T result = work.run(connection);
                connection.commit();
                return result;
            } catch (SQLException | RuntimeException e) {
                connection.rollback();
                throw e;
            } finally {
                connection.setAutoCommit(true);
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Verifier database operation failed", e);
        }
    }
}
