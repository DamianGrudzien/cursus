package io.github.damiangrudzien.cursus.jdbc.deployment;

import io.quarkus.test.QuarkusUnitTest;
import org.jboss.shrinkwrap.api.ShrinkWrap;
import org.jboss.shrinkwrap.api.spec.JavaArchive;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

public class InvalidLeaseDurationConfigTest {

    @RegisterExtension
    static final QuarkusUnitTest test = new QuarkusUnitTest()
            .setArchiveProducer(() -> ShrinkWrap.create(JavaArchive.class))
            .overrideConfigKey("quarkus.cursus.jdbc.lease-duration", "PT2S")
            .overrideConfigKey("quarkus.cursus.publish.timeout", "PT5S")
            .assertException(t -> assertTrue(
                    t.getMessage().contains("quarkus.cursus.jdbc.lease-duration (PT2S) must be greater than"),
                    "Unexpected failure: " + t));

    @Test
    void unreachableIfStartupFailedAsExpected() {
        fail("Application should have failed to start due to lease-duration <= publish.timeout");
    }
}
