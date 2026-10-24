package io.github.damiangrudzien.cursus.rabbitmq.deployment;

import io.github.damiangrudzien.cursus.core.model.OutboxEvent;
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
 * {@code exchange-type} is an enum: the config mapping rejects an unknown value at startup, also
 * one set only at runtime (an environment variable at deployment), which a build-time check never
 * sees.
 */
public class InvalidExchangeTypeConfigTest {

    @RegisterExtension
    static final QuarkusUnitTest test = new QuarkusUnitTest()
            .setArchiveProducer(() -> ShrinkWrap.create(JavaArchive.class).addClasses(StubRepository.class))
            .overrideConfigKey("quarkus.cursus.publisher.type", "rabbitmq")
            .overrideRuntimeConfigKey("quarkus.cursus.rabbitmq.exchange-type", "fanoutt")
            .assertException(t -> assertTrue(mentions(t, "quarkus.cursus.rabbitmq.exchange-type"),
                    "Unexpected failure: " + t));

    // The property name sits somewhere in the wrapped exception's chain.
    private static boolean mentions(Throwable t, String text) {
        for (Throwable cause = t; cause != null; cause = cause.getCause()) {
            if (String.valueOf(cause.getMessage()).contains(text)) {
                return true;
            }
        }
        return false;
    }

    @Test
    void unreachableIfStartupFailedAsExpected() {
        fail("Application should have failed to start due to an invalid quarkus.cursus.rabbitmq.exchange-type");
    }

    /** No storage module here; the app needs a repository to start. */
    @ApplicationScoped
    public static class StubRepository implements OutboxRepository {
        @Override public void save(OutboxEvent event) { }
        @Override public List<OutboxEvent> findPendingEvents(int batchSize) { return List.of(); }
        @Override public List<OutboxEvent> findFailedEvents(int batchSize, int maxRetryCount) { return List.of(); }
        @Override public void update(OutboxEvent event) { }
        @Override public int deletePublishedOlderThan(Duration olderThan, int batchSize) { return 0; }
        @Override public int deleteDeadOlderThan(Duration olderThan, int batchSize) { return 0; }
    }
}
