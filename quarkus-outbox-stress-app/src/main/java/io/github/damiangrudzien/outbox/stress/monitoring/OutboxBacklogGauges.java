package io.github.damiangrudzien.outbox.stress.monitoring;

import io.agroal.api.AgroalDataSource;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.quarkus.runtime.StartupEvent;
import io.quarkus.scheduler.Scheduled;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.inject.Inject;
import org.jboss.logging.Logger;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Exposes what the library itself doesn't: the outbox backlog per status and the age of the
 * oldest undelivered event (the real "outbox lag"), as Prometheus gauges.
 */
@ApplicationScoped
public class OutboxBacklogGauges {

    private static final Logger log = Logger.getLogger(OutboxBacklogGauges.class);

    private static final List<String> STATUSES = List.of("PENDING", "PROCESSING", "PUBLISHED", "FAILED", "DEAD");

    @Inject
    AgroalDataSource dataSource;

    @Inject
    MeterRegistry registry;

    private final Map<String, AtomicLong> backlog = new ConcurrentHashMap<>();
    private final AtomicLong oldestUndeliveredAgeMs = new AtomicLong();

    void register(@Observes StartupEvent event) {
        for (String status : STATUSES) {
            AtomicLong value = backlog.computeIfAbsent(status, s -> new AtomicLong());
            Gauge.builder("stress.outbox.rows", value, AtomicLong::get)
                    .tag("status", status)
                    .description("Outbox rows per status")
                    .register(registry);
        }
        Gauge.builder("stress.outbox.oldest.undelivered.age", oldestUndeliveredAgeMs, v -> v.get() / 1000.0)
                .baseUnit("seconds")
                .description("Age of the oldest PENDING/PROCESSING/FAILED outbox event")
                .register(registry);
    }

    @Scheduled(every = "5s", identity = "stress-backlog-gauges")
    void refresh() {
        try (Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement()) {
            STATUSES.forEach(s -> backlog.computeIfAbsent(s, k -> new AtomicLong()).set(0));
            try (ResultSet rs = statement.executeQuery("SELECT status, count(*) FROM outbox_events GROUP BY status")) {
                while (rs.next()) {
                    backlog.computeIfAbsent(rs.getString(1), k -> new AtomicLong()).set(rs.getLong(2));
                }
            }
            try (ResultSet rs = statement.executeQuery(
                    "SELECT min(created_at) FROM outbox_events WHERE status IN ('PENDING', 'PROCESSING', 'FAILED')")) {
                rs.next();
                Timestamp oldest = rs.getTimestamp(1);
                oldestUndeliveredAgeMs.set(oldest == null ? 0 : Duration.between(oldest.toInstant(), Instant.now()).toMillis());
            }
        } catch (SQLException e) {
            log.warnf("Cannot refresh outbox backlog gauges: %s", e.getMessage());
        }
    }
}
