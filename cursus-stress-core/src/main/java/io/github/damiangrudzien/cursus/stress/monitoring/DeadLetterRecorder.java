package io.github.damiangrudzien.cursus.stress.monitoring;

import io.github.damiangrudzien.cursus.core.monitoring.OutboxDeadEvent;
import io.github.damiangrudzien.cursus.stress.verify.VerifierStore;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.ObservesAsync;
import jakarta.inject.Inject;
import org.eclipse.microprofile.config.inject.ConfigProperty;

/**
 * The dead-letter process the library's docs ask for: every {@link OutboxDeadEvent} is copied
 * into the verifier database's {@code dead_letter}. The report compares it with the DEAD outbox
 * events, which checks that the async CDI notification actually reaches observers under load.
 */
@ApplicationScoped
public class DeadLetterRecorder {

    @Inject
    VerifierStore store;

    @ConfigProperty(name = "stress.instance-id")
    String instanceId;

    void onDead(@ObservesAsync OutboxDeadEvent deadEvent) {
        store.recordDeadLetter(deadEvent.getOutboxEvent(), deadEvent.getTotalAttempts(), instanceId);
    }
}
