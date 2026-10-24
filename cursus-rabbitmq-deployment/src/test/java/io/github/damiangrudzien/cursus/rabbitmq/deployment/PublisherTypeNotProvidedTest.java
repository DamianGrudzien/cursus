package io.github.damiangrudzien.cursus.rabbitmq.deployment;

import io.quarkus.test.QuarkusUnitTest;
import org.jboss.shrinkwrap.api.ShrinkWrap;
import org.jboss.shrinkwrap.api.spec.JavaArchive;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/** Only cursus-rabbitmq on the classpath, publisher.type left at its default (kafka): the build says what to set. */
public class PublisherTypeNotProvidedTest {

    @RegisterExtension
    static final QuarkusUnitTest test = new QuarkusUnitTest()
            .setArchiveProducer(() -> ShrinkWrap.create(JavaArchive.class))
            .assertException(t -> assertTrue(
                    t.getMessage().contains("quarkus.cursus.publisher.type=kafka is not provided by any publisher module")
                            && t.getMessage().contains("to rabbitmq"),
                    "Unexpected failure: " + t));

    @Test
    void unreachableIfStartupFailedAsExpected() {
        fail("Application should have failed to start: no kafka publisher module on the classpath");
    }
}
