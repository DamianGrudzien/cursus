package io.github.damiangrudzien.cursus.rabbitmq.deployment;

import io.quarkus.test.QuarkusUnitTest;
import org.jboss.shrinkwrap.api.ShrinkWrap;
import org.jboss.shrinkwrap.api.spec.JavaArchive;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * An invalid {@code uri}, also one set only at runtime, stops the application at startup instead of
 * failing every publish.
 */
public class InvalidUriConfigTest {

    @RegisterExtension
    static final QuarkusUnitTest test = new QuarkusUnitTest()
            .setArchiveProducer(() -> ShrinkWrap.create(JavaArchive.class)
                    .addClasses(InvalidExchangeTypeConfigTest.StubRepository.class))
            .overrideConfigKey("quarkus.cursus.publisher.type", "rabbitmq")
            .overrideRuntimeConfigKey("quarkus.cursus.rabbitmq.uri", "http://user:secret@broker/")
            .assertException(t -> assertTrue(mentions(t, "quarkus.cursus.rabbitmq.uri"), "Unexpected failure: " + t));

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
        fail("Application should have failed to start due to an invalid quarkus.cursus.rabbitmq.uri");
    }
}
