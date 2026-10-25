package io.github.damiangrudzien.cursus.mongodb.deployment;

import io.quarkus.test.QuarkusUnitTest;
import org.jboss.shrinkwrap.api.ShrinkWrap;
import org.jboss.shrinkwrap.api.spec.JavaArchive;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/** A MongoDB lease not longer than the publish timeout fails the build, like the JDBC one. */
public class InvalidLeaseDurationConfigTest {

    @RegisterExtension
    static final QuarkusUnitTest test = new QuarkusUnitTest()
            .setArchiveProducer(() -> ShrinkWrap.create(JavaArchive.class))
            .overrideConfigKey("quarkus.cursus.repository.type", "mongodb")
            .overrideConfigKey("quarkus.cursus.mongodb.lease-duration", "PT2S")
            .overrideConfigKey("quarkus.cursus.publish.timeout", "PT5S")
            .assertException(t -> assertTrue(
                    String.valueOf(t.getMessage()).contains("quarkus.cursus.mongodb.lease-duration (PT2S) must be greater than"),
                    "Unexpected failure: " + t));

    @Test
    void unreachableIfTheBuildFailedAsExpected() {
        fail("The build should have failed for a lease shorter than the publish timeout");
    }
}
