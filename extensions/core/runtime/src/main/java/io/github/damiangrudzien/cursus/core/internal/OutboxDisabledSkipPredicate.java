package io.github.damiangrudzien.cursus.core.internal;

import io.github.damiangrudzien.cursus.core.config.OutboxConfig;
import io.quarkus.runtime.ShutdownEvent;
import io.quarkus.runtime.StartupEvent;
import io.quarkus.scheduler.ScheduledExecution;
import io.quarkus.scheduler.Scheduled;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.inject.Inject;

/**
 * Skips the scheduled jobs of {@link OutboxProcessor} while {@code quarkus.cursus.enabled=false}
 * and whenever the application is not running.
 * <p>
 * The scheduler can fire after the container destroyed the beans during shutdown, and calling a
 * job then creates a new {@link OutboxProcessor} that knows nothing of the shutdown: it would claim
 * events it can't finish. So, like {@code Scheduled.ApplicationNotRunning}, "running" is instance
 * state only {@code StartupEvent} sets: a predicate re-created after shutdown starts out not running.
 */
@ApplicationScoped
public class OutboxDisabledSkipPredicate implements Scheduled.SkipPredicate {

    private final OutboxConfig config;
    private volatile boolean running;

    @Inject
    public OutboxDisabledSkipPredicate(OutboxConfig config) {
        this.config = config;
    }

    void started(@Observes StartupEvent event) {
        running = true;
    }

    void stopped(@Observes ShutdownEvent event) {
        running = false;
    }

    @Override
    public boolean test(ScheduledExecution execution) {
        return !running || !config.enabled();
    }
}
