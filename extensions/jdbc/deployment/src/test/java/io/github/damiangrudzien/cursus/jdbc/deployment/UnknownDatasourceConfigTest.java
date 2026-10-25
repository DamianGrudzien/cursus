package io.github.damiangrudzien.cursus.jdbc.deployment;

import io.quarkus.test.QuarkusUnitTest;
import org.jboss.shrinkwrap.api.ShrinkWrap;
import org.jboss.shrinkwrap.api.spec.JavaArchive;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/** A {@code quarkus.cursus.jdbc.datasource} that names no configured datasource fails the build. */
public class UnknownDatasourceConfigTest {

    @RegisterExtension
    static final QuarkusUnitTest test = new QuarkusUnitTest()
            .setArchiveProducer(() -> ShrinkWrap.create(JavaArchive.class))
            .overrideConfigKey("quarkus.cursus.jdbc.datasource", "nope")
            .assertException(t -> assertTrue(
                    String.valueOf(t.getMessage()).contains("quarkus.cursus.jdbc.datasource=nope names no configured JDBC datasource"),
                    "Unexpected failure: " + t));

    @Test
    void unreachableIfTheBuildFailedAsExpected() {
        fail("The build should have failed for an unknown quarkus.cursus.jdbc.datasource");
    }
}
