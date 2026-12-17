package io.github.damiangrudzien.cursus.kafka.deployment;

import io.quarkus.test.QuarkusUnitTest;
import org.jboss.shrinkwrap.api.ShrinkWrap;
import org.jboss.shrinkwrap.api.spec.JavaArchive;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Idempotence turned off through {@code properties.enable.idempotence}, which overrides the named
 * option, warns like {@code enable-idempotence=false} does.
 */
public class IdempotenceOffWarningTest {

    @RegisterExtension
    static final QuarkusUnitTest test = new QuarkusUnitTest()
            .setArchiveProducer(() -> ShrinkWrap.create(JavaArchive.class).addClasses(StubRepository.class))
            .overrideConfigKey("quarkus.kafka.devservices.enabled", "false")
            .overrideConfigKey("quarkus.cursus.kafka.producer.properties.enable.idempotence", "false")
            .setLogRecordPredicate(r -> r.getLoggerName().equals(QuarkusKafkaBuildSteps.class.getName()))
            .assertLogRecords(records -> assertTrue(
                    records.stream().anyMatch(r -> r.getMessage().contains("idempotence is off")),
                    "No idempotence warning among " + records));

    @Test
    void startsWithTheWarning() {
    }
}
