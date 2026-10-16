package io.github.damiangrudzien.cursus.stress.monitoring;

import io.agroal.api.AgroalDataSource;
import io.github.damiangrudzien.cursus.core.model.OutboxEvent;
import io.github.damiangrudzien.cursus.core.monitoring.OutboxDeadEvent;
import io.quarkus.narayana.jta.QuarkusTransaction;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.ObservesAsync;
import jakarta.inject.Inject;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.jboss.logging.Logger;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;

/**
 * The dead-letter process the library's docs ask for: every {@link OutboxDeadEvent} is copied
 * into {@code dead_letter}. The report compares it with the number of DEAD outbox rows, which
 * checks that the async CDI notification actually reaches observers under load.
 */
@ApplicationScoped
public class DeadLetterRecorder {

    private static final Logger log = Logger.getLogger(DeadLetterRecorder.class);

    private static final String INSERT_SQL = """
            INSERT INTO dead_letter (event_id, event_type, aggregate_type, aggregate_id, attempts,
                                     last_error, recorded_at, recorded_by)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (event_id) DO NOTHING
            """;

    @Inject
    AgroalDataSource dataSource;

    @ConfigProperty(name = "stress.instance-id")
    String instanceId;

    void onDead(@ObservesAsync OutboxDeadEvent deadEvent) {
        OutboxEvent event = deadEvent.getOutboxEvent();
        QuarkusTransaction.requiringNew().run(() -> insert(event, deadEvent.getTotalAttempts()));
    }

    private void insert(OutboxEvent event, int attempts) {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement ps = connection.prepareStatement(INSERT_SQL)) {
            ps.setString(1, event.getId());
            ps.setString(2, event.getEventType());
            ps.setString(3, event.getAggregateType());
            ps.setString(4, event.getAggregateId());
            ps.setInt(5, attempts);
            ps.setString(6, event.getLastError());
            ps.setTimestamp(7, Timestamp.from(Instant.now()));
            ps.setString(8, instanceId);
            ps.executeUpdate();
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot record dead letter " + event.getId(), e);
        }
    }
}
