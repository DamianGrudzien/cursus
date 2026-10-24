package io.github.damiangrudzien.cursus.core.deployment;

import io.quarkus.test.QuarkusUnitTest;
import org.jboss.shrinkwrap.api.ShrinkWrap;
import org.jboss.shrinkwrap.api.spec.JavaArchive;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

public class InvalidRetryMaxDelayConfigTest {

    @RegisterExtension
    static final QuarkusUnitTest test = new QuarkusUnitTest()
            .setArchiveProducer(() -> ShrinkWrap.create(JavaArchive.class))
            .overrideConfigKey("quarkus.cursus.retry.base-delay", "PT1M")
            .overrideConfigKey("quarkus.cursus.retry.max-delay", "PT30S")
            .assertException(t -> assertTrue(
                    t.getMessage().contains("quarkus.cursus.retry.max-delay (PT30S) must be at least quarkus.cursus.retry.base-delay (PT1M)"),
                    "Unexpected failure: " + t));

    @Test
    void unreachableIfStartupFailedAsExpected() {
        fail("Application should have failed to start due to quarkus.cursus.retry.max-delay below base-delay");
    }
}
