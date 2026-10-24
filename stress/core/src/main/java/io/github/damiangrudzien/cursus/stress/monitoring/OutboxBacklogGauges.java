package io.github.damiangrudzien.cursus.stress.monitoring;

import io.github.damiangrudzien.cursus.stress.storage.StorageInspector;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.quarkus.runtime.StartupEvent;
import io.quarkus.scheduler.Scheduled;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.inject.Inject;
import org.jboss.logging.Logger;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Exposes what the library's own {@code cursus.backlog.*} gauges don't: the outbox events of every
 * status (PROCESSING and PUBLISHED included) and the age of the oldest undelivered event, PENDING,
 * PROCESSING or FAILED (the real "outbox lag"), as Prometheus gauges.
 */
@ApplicationScoped
public class OutboxBacklogGauges {

    private static final Logger log = Logger.getLogger(OutboxBacklogGauges.class);

    @Inject
    StorageInspector storage;

    @Inject
    MeterRegistry registry;

    private final Map<String, AtomicLong> backlog = new ConcurrentHashMap<>();
    private final AtomicLong oldestUndeliveredAgeMs = new AtomicLong();

    void register(@Observes StartupEvent event) {
        for (String status : StorageInspector.STATUSES) {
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
        try {
            StorageInspector.Backlog current = storage.backlog();
            current.rowsByStatus().forEach((status, count) -> backlog.computeIfAbsent(status, k -> new AtomicLong()).set(count));
            Instant oldest = current.oldestUndeliveredCreatedAt();
            oldestUndeliveredAgeMs.set(oldest == null ? 0 : Duration.between(oldest, Instant.now()).toMillis());
        } catch (RuntimeException e) {
            log.warnf("Cannot refresh outbox backlog gauges: %s", e.getMessage());
        }
    }
}
