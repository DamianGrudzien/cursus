package io.github.damiangrudzien.outbox.core.internal;

import io.github.damiangrudzien.outbox.core.config.OutboxConfig;
import io.quarkus.scheduler.ScheduledExecution;
import io.quarkus.scheduler.Scheduled;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;

/**
 * {@code skipExecutionIf} predicate for every {@code @Scheduled} job on {@link OutboxProcessor}.
 * <p>
 * Before this, {@code quarkus.outbox.enabled=false} was checked inside each job's own method body — the
 * job still fired on schedule, still showed up as an execution in the Quarkus Scheduler's own
 * metrics/logging, and just returned immediately having done nothing. A {@code skipExecutionIf}
 * predicate is evaluated by the scheduler itself before the method is invoked at all, so a
 * disabled outbox produces zero scheduler executions instead of a steady stream of empty ones.
 */
@ApplicationScoped
public class OutboxDisabledSkipPredicate implements Scheduled.SkipPredicate {

    private final OutboxConfig config;

    @Inject
    public OutboxDisabledSkipPredicate(OutboxConfig config) {
        this.config = config;
    }

    @Override
    public boolean test(ScheduledExecution execution) {
        return !config.enabled();
    }
}
