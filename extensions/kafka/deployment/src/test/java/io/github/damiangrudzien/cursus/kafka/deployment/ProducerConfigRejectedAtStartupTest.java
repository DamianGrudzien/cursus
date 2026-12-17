package io.github.damiangrudzien.cursus.kafka.deployment;

import io.quarkus.test.QuarkusUnitTest;
import org.jboss.shrinkwrap.api.ShrinkWrap;
import org.jboss.shrinkwrap.api.spec.JavaArchive;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * A producer configuration Kafka rejects (here {@code acks=1} with idempotence on) stops the
 * application at startup, also when set only at runtime, instead of failing every publish.
 */
public class ProducerConfigRejectedAtStartupTest {

    @RegisterExtension
    static final QuarkusUnitTest test = new QuarkusUnitTest()
            .setArchiveProducer(() -> ShrinkWrap.create(JavaArchive.class).addClasses(StubRepository.class))
            .overrideConfigKey("quarkus.kafka.devservices.enabled", "false")
            .overrideRuntimeConfigKey("quarkus.cursus.kafka.producer.acks", "1")
            .assertException(t -> assertTrue(mentions(t, "acks"), "Unexpected failure: " + t));

    // The client's message sits somewhere in the wrapped exception's chain.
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
        fail("Application should have failed to start: acks=1 needs enable-idempotence=false");
    }
}
