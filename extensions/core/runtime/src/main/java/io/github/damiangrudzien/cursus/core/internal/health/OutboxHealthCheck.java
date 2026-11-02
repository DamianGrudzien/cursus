package io.github.damiangrudzien.cursus.core.internal.health;

import io.github.damiangrudzien.cursus.core.config.OutboxConfig;
import io.github.damiangrudzien.cursus.core.internal.OutboxMetrics;
import io.github.damiangrudzien.cursus.core.spi.OutboxBacklogStats;
import jakarta.inject.Inject;
import org.eclipse.microprofile.health.HealthCheck;
import org.eclipse.microprofile.health.HealthCheckResponse;
import org.eclipse.microprofile.health.HealthCheckResponseBuilder;
import org.eclipse.microprofile.health.Readiness;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/**
 * The "Cursus outbox" readiness check. It reports the snapshot behind the {@code cursus.backlog.*}
 * gauges, so a probe never queries the storage, and is UP unless a {@code quarkus.cursus.health.*}
 * threshold is exceeded. A broker outage alone never turns it DOWN: the application must keep
 * accepting writes then, which is what the outbox is for.
 * <p>
 * No bean-defining annotation: {@code cursus-core} is a bean archive, so this class would become a
 * bean in applications without the health API. The deployment module registers it.
 */
@Readiness
public class OutboxHealthCheck implements HealthCheck {

    static final String NAME = "Cursus outbox";

    @Inject
    OutboxMetrics metrics;

    @Inject
    OutboxConfig config;

    @Override
    public HealthCheckResponse call() {
        HealthCheckResponseBuilder response = HealthCheckResponse.named(NAME);
        Optional<OutboxMetrics.BacklogMeasurement> measurement = metrics.latestBacklog();
        if (measurement.isEmpty()) {
            return response.up().withData("backlog", "not measured yet").build();
        }

        OutboxBacklogStats stats = measurement.get().stats();
        response.withData("pending", stats.pendingCount())
                .withData("failed", stats.failedCount())
                .withData("dead", stats.deadCount())
                .withData("oldestPendingAgeSeconds", stats.oldestPendingAgeSeconds())
                .withData("blockedAggregates", stats.blockedAggregates())
                .withData("measuredAt", measurement.get().measuredAt().toString());

        List<String> exceeded = new ArrayList<>();
        config.health().maxOldestPendingAge()
                .filter(max -> Duration.ofSeconds(stats.oldestPendingAgeSeconds()).compareTo(max) > 0)
                .ifPresent(max -> exceeded.add("oldest PENDING event older than " + max));
        config.health().maxDead()
                .filter(max -> stats.deadCount() > max)
                .ifPresent(max -> exceeded.add("more than " + max + " DEAD event(s)"));
        if (exceeded.isEmpty()) {
            return response.up().build();
        }
        return response.down().withData("reason", String.join("; ", exceeded)).build();
    }
}
