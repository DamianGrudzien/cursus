package io.github.damiangrudzien.cursus.core.deployment;

import io.quarkus.test.QuarkusUnitTest;
import org.jboss.shrinkwrap.api.ShrinkWrap;
import org.jboss.shrinkwrap.api.spec.JavaArchive;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

public class InvalidHealthThresholdConfigTest {

    @RegisterExtension
    static final QuarkusUnitTest test = new QuarkusUnitTest()
            .setArchiveProducer(() -> ShrinkWrap.create(JavaArchive.class))
            .overrideConfigKey("quarkus.cursus.health.max-dead", "-1")
            .assertException(t -> assertTrue(
                    String.valueOf(t.getMessage()).contains("quarkus.cursus.health.max-dead must not be negative"),
                    "Unexpected failure: " + t));

    @Test
    void unreachableIfTheBuildFailedAsExpected() {
        fail("The build should have failed for a negative quarkus.cursus.health.max-dead");
    }
}
