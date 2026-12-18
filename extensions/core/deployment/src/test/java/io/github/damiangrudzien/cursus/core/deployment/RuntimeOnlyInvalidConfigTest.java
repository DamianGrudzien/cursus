package io.github.damiangrudzien.cursus.core.deployment;

import io.github.damiangrudzien.cursus.core.model.OutboxEvent;
import io.github.damiangrudzien.cursus.core.spi.OutboxEventPublisher;
import io.github.damiangrudzien.cursus.core.spi.OutboxRepository;
import io.quarkus.test.QuarkusUnitTest;
import jakarta.enterprise.context.ApplicationScoped;
import org.jboss.shrinkwrap.api.ShrinkWrap;
import org.jboss.shrinkwrap.api.spec.JavaArchive;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.time.Duration;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * A value that is only wrong at runtime — like an environment variable set at
 * deployment — passes the build-time check (it never sees it) and must still stop the
 * application from starting, via {@code OutboxConfigRecorder} at RUNTIME_INIT.
 * {@code overrideRuntimeConfigKey} sets the property for the runtime phase only.
 */
public class RuntimeOnlyInvalidConfigTest {

    @RegisterExtension
    static final QuarkusUnitTest test = new QuarkusUnitTest()
            .setArchiveProducer(() -> ShrinkWrap.create(JavaArchive.class)
                    .addClasses(StubRepository.class, StubPublisher.class))
            .overrideRuntimeConfigKey("quarkus.cursus.polling.batch-size", "0")
            .assertException(t -> assertTrue(
                    rootMessage(t).contains("quarkus.cursus.polling.batch-size must be between 1 and 10000"),
                    "Unexpected failure: " + t));

    @Test
    void unreachableIfStartupFailedAsExpected() {
        fail("Application should have failed to start due to a runtime-only invalid quarkus.cursus.polling.batch-size");
    }

    private static String rootMessage(Throwable t) {
        StringBuilder messages = new StringBuilder();
        for (Throwable cause = t; cause != null; cause = cause.getCause()) {
            messages.append(cause.getMessage()).append('\n');
        }
        return messages.toString();
    }

    /** Core has no storage/publisher of its own; the app needs one of each to start. */
    @ApplicationScoped
    public static class StubRepository implements OutboxRepository {
        @Override public void save(OutboxEvent event) { }
        @Override public List<OutboxEvent> findPendingEvents(int batchSize) { return List.of(); }
        @Override public List<OutboxEvent> findFailedEvents(int batchSize, int maxRetryCount) { return List.of(); }
        @Override public void update(OutboxEvent event) { }
        @Override public int deletePublishedOlderThan(Duration olderThan, int batchSize) { return 0; }
        @Override public int deleteDeadOlderThan(Duration olderThan, int batchSize) { return 0; }
    }

    @ApplicationScoped
    public static class StubPublisher implements OutboxEventPublisher {
        @Override public void publish(OutboxEvent event) { }
    }
}
