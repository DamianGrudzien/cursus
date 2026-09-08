package io.github.damiangrudzien.outbox.core.deployment;

import io.quarkus.test.QuarkusUnitTest;
import org.jboss.shrinkwrap.api.ShrinkWrap;
import org.jboss.shrinkwrap.api.spec.JavaArchive;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

public class InvalidPublishTimeoutConfigTest {

    @RegisterExtension
    static final QuarkusUnitTest test = new QuarkusUnitTest()
            .setArchiveProducer(() -> ShrinkWrap.create(JavaArchive.class))
            .overrideConfigKey("outbox.publish.timeout-seconds", "0")
            .assertException(t -> assertTrue(
                    t.getMessage().contains("outbox.publish.timeout-seconds must be positive"),
                    "Unexpected failure: " + t));

    @Test
    void unreachableIfStartupFailedAsExpected() {
        fail("Application should have failed to start due to invalid outbox.publish.timeout-seconds");
    }
}
