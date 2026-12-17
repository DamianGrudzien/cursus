package io.github.damiangrudzien.cursus.core.deployment;

import io.quarkus.test.QuarkusUnitTest;
import org.jboss.shrinkwrap.api.ShrinkWrap;
import org.jboss.shrinkwrap.api.spec.JavaArchive;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

public class InvalidStatsIntervalConfigTest {

    @RegisterExtension
    static final QuarkusUnitTest test = new QuarkusUnitTest()
            .setArchiveProducer(() -> ShrinkWrap.create(JavaArchive.class))
            .overrideConfigKey("quarkus.cursus.metrics.stats-interval", "PT0S")
            .assertException(t -> assertTrue(
                    String.valueOf(t.getMessage()).contains(
                            "quarkus.cursus.metrics.stats-interval must be positive"),
                    "Unexpected failure: " + t));

    @Test
    void unreachableIfTheBuildFailedAsExpected() {
        fail("The build should have failed for a zero quarkus.cursus.metrics.stats-interval");
    }
}
