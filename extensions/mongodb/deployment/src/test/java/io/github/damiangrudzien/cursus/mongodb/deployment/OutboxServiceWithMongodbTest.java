package io.github.damiangrudzien.cursus.mongodb.deployment;

import io.github.damiangrudzien.cursus.core.model.OutboxEvent;
import io.github.damiangrudzien.cursus.core.service.OutboxService;
import io.github.damiangrudzien.cursus.core.spi.OutboxEventPublisher;
import io.quarkus.arc.Unremovable;
import io.quarkus.test.QuarkusUnitTest;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import org.jboss.shrinkwrap.api.ShrinkWrap;
import org.jboss.shrinkwrap.api.spec.JavaArchive;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * With MongoDB storage, an application that injects {@code OutboxService} — directly or through
 * {@code Instance} — fails the build with a message pointing at {@code MongoOutboxService},
 * instead of failing on its first {@code publish()} at runtime.
 */
public class OutboxServiceWithMongodbTest {

    @RegisterExtension
    static final QuarkusUnitTest test = new QuarkusUnitTest()
            .setArchiveProducer(() -> ShrinkWrap.create(JavaArchive.class)
                    .addClasses(DirectUser.class, LookupUser.class, StubPublisher.class))
            .overrideConfigKey("quarkus.cursus.repository.type", "mongodb")
            .overrideConfigKey("quarkus.mongodb.devservices.enabled", "false")
            .overrideConfigKey("quarkus.mongodb.connection-string", "mongodb://localhost:1")
            .assertException(t -> {
                String message = String.valueOf(t.getMessage());
                assertTrue(message.contains("OutboxService can't be used with MongoDB storage")
                        && message.contains("MongoOutboxService"), "Unexpected failure: " + t);
                assertTrue(message.contains("DirectUser") && message.contains("LookupUser"),
                        "both injection points should be reported: " + message);
            });

    @Test
    void unreachableIfTheBuildFailedAsExpected() {
        fail("The build should have failed: OutboxService is injected with quarkus.cursus.repository.type=mongodb");
    }

    // @Unremovable: ArC drops unused beans (and their injection points) before validation; in a
    // real application the class using OutboxService is in use, e.g. a REST resource.
    @Unremovable
    @ApplicationScoped
    public static class DirectUser {
        @Inject
        OutboxService outboxService;
    }

    @Unremovable
    @ApplicationScoped
    public static class LookupUser {
        @Inject
        Instance<OutboxService> outboxService;
    }

    @ApplicationScoped
    public static class StubPublisher implements OutboxEventPublisher {
        @Override
        public void publish(OutboxEvent event) {
        }
    }
}
