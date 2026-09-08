package io.github.damiangrudzien.outbox.core.deployment;

import io.quarkus.test.QuarkusUnitTest;
import org.jboss.shrinkwrap.api.ShrinkWrap;
import org.jboss.shrinkwrap.api.spec.JavaArchive;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

public class InvalidDeadRetentionDaysConfigTest {

    @RegisterExtension
    static final QuarkusUnitTest test = new QuarkusUnitTest()
            .setArchiveProducer(() -> ShrinkWrap.create(JavaArchive.class))
            .overrideConfigKey("outbox.cleanup.dead-retention-days", "-1")
            .assertException(t -> assertTrue(
                    t.getMessage().contains("outbox.cleanup.dead-retention-days must not be negative"),
                    "Unexpected failure: " + t));

    @Test
    void unreachableIfStartupFailedAsExpected() {
        fail("Application should have failed to start due to invalid outbox.cleanup.dead-retention-days");
    }
}
