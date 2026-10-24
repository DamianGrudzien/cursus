package io.github.damiangrudzien.cursus.stress.verify;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.quarkus.runtime.ShutdownEvent;
import io.quarkus.runtime.StartupEvent;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.inject.Inject;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.jboss.logging.Logger;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Independent downstream consumer: reads every event the app publishes through the broker's
 * {@link VerifierSource} and records each delivery through {@link VerifierStore}, so the report can
 * compare what the outbox claims it published with what actually arrived. Deliberately uses the
 * broker's raw client with manual acknowledgement (not the producer side's config or any library
 * code) to stay an unbiased observer.
 */
@ApplicationScoped
public class EventVerifier {

    private static final Logger log = Logger.getLogger(EventVerifier.class);

    @ConfigProperty(name = "stress.verifier.enabled")
    boolean enabled;

    @Inject
    VerifierSource source;

    @Inject
    VerifierStore store;

    @Inject
    MeterRegistry registry;

    private volatile boolean running;
    private Thread thread;

    void start(@Observes StartupEvent event) {
        if (!enabled) {
            log.info("Event verifier disabled on this replica");
            return;
        }
        running = true;
        thread = new Thread(this::run, "stress-verifier");
        thread.setDaemon(true);
        thread.start();
    }

    void stop(@Observes ShutdownEvent event) throws InterruptedException {
        running = false;
        source.wakeup();
        if (thread != null) {
            thread.join(TimeUnit.SECONDS.toMillis(10));
        }
    }

    public boolean isEnabled() {
        return enabled;
    }

    private void run() {
        Counter received = registry.counter("stress.verifier.records");
        Counter duplicates = registry.counter("stress.verifier.duplicates");
        Counter violations = registry.counter("stress.verifier.ordering.violations");

        source.open(() -> running);
        try {
            while (running) {
                List<ReceivedEvent> batch = source.poll(Duration.ofMillis(500));
                if (batch.isEmpty()) {
                    continue;
                }
                try {
                    VerifierStore.BatchResult result = store.store(batch);
                    received.increment(batch.size());
                    duplicates.increment(result.duplicates());
                    violations.increment(result.orderingViolations());
                    source.commit();
                } catch (RuntimeException e) {
                    log.warnf("Verifier could not store a batch, re-reading it: %s", e.getMessage());
                    source.rewind();
                    KafkaVerifierSource.sleep(1000);
                }
            }
        } finally {
            source.close();
        }
    }
}
