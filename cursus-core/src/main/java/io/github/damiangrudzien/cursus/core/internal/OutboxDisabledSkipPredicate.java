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
 * {@code skipExecutionIf} predicate for every {@code @Scheduled} job on {@link OutboxProcessor}:
 * skips while {@code quarkus.cursus.enabled=false}, and whenever the application is not running.
 * <p>
 * Disabled: checked by the scheduler itself before the method is invoked at all, so a disabled
 * outbox produces zero scheduler executions instead of a steady stream of empty ones.
 * <p>
 * Not running: the scheduler can still fire after the container has destroyed the application
 * beans during shutdown, and calling a job then re-creates a fresh {@link OutboxProcessor} that
 * knows nothing about the shutdown - it claimed events, sent them to the already closed Kafka
 * producer and failed to persist the outcomes once the storage client closed, leaving leases that
 * another instance recovered only after they expired (stress {@code cold-start-outage}). Like
 * {@code Scheduled.ApplicationNotRunning}, "running" is instance state that only a
 * {@code StartupEvent} sets: a predicate re-created after shutdown starts out "not running".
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
