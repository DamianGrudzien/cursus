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
 * Readiness check "Cursus outbox", active when the application has {@code quarkus-smallrye-health}
 * (registered by {@code QuarkusCoreBuildSteps} through a {@code HealthBuildItem}, switched off with
 * {@code quarkus.cursus.health.enabled=false}).
 * <p>
 * Reports the backlog the {@code cursus.backlog.*} gauges show — the last
 * {@code quarkus.cursus.metrics.stats-interval} snapshot, so a probe never queries the storage —
 * and is UP unless a configured threshold ({@code quarkus.cursus.health.*}) is exceeded. A broker
 * outage alone never turns it DOWN: the application must keep accepting writes then (that's what
 * the outbox is for), and a DOWN readiness would take every instance out of the load balancer.
 * <p>
 * No bean-defining annotation on purpose: {@code cursus-core} is a bean archive, and an annotated
 * class would become a bean in applications that don't have the health API at all.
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
