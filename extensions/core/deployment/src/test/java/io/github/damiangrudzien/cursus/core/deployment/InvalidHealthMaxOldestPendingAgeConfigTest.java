package io.github.damiangrudzien.cursus.core.deployment;

import io.quarkus.test.QuarkusUnitTest;
import org.jboss.shrinkwrap.api.ShrinkWrap;
import org.jboss.shrinkwrap.api.spec.JavaArchive;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

public class InvalidHealthMaxOldestPendingAgeConfigTest {

    @RegisterExtension
    static final QuarkusUnitTest test = new QuarkusUnitTest()
            .setArchiveProducer(() -> ShrinkWrap.create(JavaArchive.class))
            .overrideConfigKey("quarkus.cursus.health.max-oldest-pending-age", "PT0S")
            .assertException(t -> assertTrue(
                    String.valueOf(t.getMessage()).contains(
                            "quarkus.cursus.health.max-oldest-pending-age must be positive"),
                    "Unexpected failure: " + t));

    @Test
    void unreachableIfTheBuildFailedAsExpected() {
        fail("The build should have failed for a zero quarkus.cursus.health.max-oldest-pending-age");
    }
}
