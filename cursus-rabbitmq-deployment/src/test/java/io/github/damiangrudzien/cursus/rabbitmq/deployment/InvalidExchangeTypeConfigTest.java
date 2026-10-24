package io.github.damiangrudzien.cursus.rabbitmq.deployment;

import io.quarkus.test.QuarkusUnitTest;
import org.jboss.shrinkwrap.api.ShrinkWrap;
import org.jboss.shrinkwrap.api.spec.JavaArchive;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

public class InvalidExchangeTypeConfigTest {

    @RegisterExtension
    static final QuarkusUnitTest test = new QuarkusUnitTest()
            .setArchiveProducer(() -> ShrinkWrap.create(JavaArchive.class))
            .overrideConfigKey("quarkus.cursus.publisher.type", "rabbitmq")
            .overrideConfigKey("quarkus.cursus.rabbitmq.exchange-type", "fanoutt")
            .assertException(t -> assertTrue(
                    t.getMessage().contains("quarkus.cursus.rabbitmq.exchange-type must be one of"),
                    "Unexpected failure: " + t));

    @Test
    void unreachableIfStartupFailedAsExpected() {
        fail("Application should have failed to start due to an invalid quarkus.cursus.rabbitmq.exchange-type");
    }
}
