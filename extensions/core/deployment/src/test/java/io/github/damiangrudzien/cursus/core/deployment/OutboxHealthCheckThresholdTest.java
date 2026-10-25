package io.github.damiangrudzien.cursus.core.deployment;

import io.quarkus.test.QuarkusUnitTest;
import org.jboss.shrinkwrap.api.ShrinkWrap;
import org.jboss.shrinkwrap.api.spec.JavaArchive;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static io.restassured.RestAssured.when;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;

/** {@code quarkus.cursus.health.max-dead} exceeded (3 DEAD events, at most 2 allowed): readiness DOWN. */
public class OutboxHealthCheckThresholdTest {

    @RegisterExtension
    static final QuarkusUnitTest test = new QuarkusUnitTest()
            .setArchiveProducer(() -> ShrinkWrap.create(JavaArchive.class).addClasses(HealthStubs.class,
                    HealthStubs.StatsRepository.class, HealthStubs.Publisher.class))
            .overrideConfigKey("quarkus.cursus.metrics.stats-interval", "PT0.2S")
            .overrideConfigKey("quarkus.cursus.health.max-dead", "2");

    @Test
    void readinessIsDownOnceAThresholdIsExceeded() {
        HealthStubs.awaitReadiness(() -> when().get("/q/health/ready").then()
                .statusCode(503)
                .body("checks.find { it.name == 'Cursus outbox' }.status", equalTo("DOWN"))
                .body("checks.find { it.name == 'Cursus outbox' }.data.reason", containsString("DEAD")));
    }
}
