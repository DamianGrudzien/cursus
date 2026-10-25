package io.github.damiangrudzien.cursus.core.deployment;

import io.quarkus.test.QuarkusUnitTest;
import org.jboss.shrinkwrap.api.ShrinkWrap;
import org.jboss.shrinkwrap.api.spec.JavaArchive;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static io.restassured.RestAssured.when;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;

/**
 * With {@code quarkus-smallrye-health}, readiness carries the "Cursus outbox" check: UP, with the
 * backlog of the last stats refresh as data (the stub storage reports 3 DEAD events), as long as
 * no threshold is set.
 */
public class OutboxHealthCheckTest {

    @RegisterExtension
    static final QuarkusUnitTest test = new QuarkusUnitTest()
            .setArchiveProducer(() -> ShrinkWrap.create(JavaArchive.class).addClasses(HealthStubs.class,
                    HealthStubs.StatsRepository.class, HealthStubs.Publisher.class))
            .overrideConfigKey("quarkus.cursus.metrics.stats-interval", "PT0.2S");

    @Test
    void readinessReportsTheBacklogAndIsUp() {
        HealthStubs.awaitReadiness(() -> when().get("/q/health/ready").then()
                .statusCode(200)
                .body("checks.name", hasItem("Cursus outbox"))
                .body("checks.find { it.name == 'Cursus outbox' }.status", equalTo("UP"))
                .body("checks.find { it.name == 'Cursus outbox' }.data.dead", equalTo(3)));
    }
}
