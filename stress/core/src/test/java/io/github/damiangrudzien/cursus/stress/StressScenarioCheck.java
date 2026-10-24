package io.github.damiangrudzien.cursus.stress;

import io.restassured.http.ContentType;
import io.restassured.path.json.JsonPath;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static io.restassured.RestAssured.given;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A condensed version of the docker-compose scenarios on a single replica (Dev Services storage,
 * verifier database and Kafka), shared by every stress app: each one runs it as its own
 * {@code @QuarkusTest StressScenarioIT extends StressScenarioCheck}. Concurrent business load with
 * intentional rollbacks, poison events, injected broker failures and lost acks, then a check of
 * every invariant in the report - both before and after the DEAD events are requeued (the
 * requeued events must still arrive ahead of the later events of their aggregates they were
 * blocking).
 * <p>
 * Inventory traffic is spread over 50 SKUs on purpose: the outbox delivers at most one claimable
 * prefix per aggregate per polling cycle, so a handful of very hot SKUs would turn this into a
 * multi-minute drain (that limit has its own {@code hot-aggregates} scenario in
 * {@code scripts/stress.sh}).
 */
public abstract class StressScenarioCheck {

    @Test
    void givenLoadWithRollbacksPoisonAndBrokerChaos_whenOutboxDrains_thenNoLossNoPhantomsNoReordering() {
        given().contentType(ContentType.JSON)
                .body("{\"failureRate\": 0.1, \"ackLossRate\": 0.03, \"extraLatencyMs\": 0}")
                .put("/stress/chaos").then().statusCode(200);
        given().contentType(ContentType.JSON)
                .body("""
                        {"ratePerSecond": 150, "durationSeconds": 20, "threads": 12, "inventoryShare": 0.2,
                         "hotSkus": 50, "rollbackRate": 0.05, "poisonRate": 0.01}
                        """)
                .post("/stress/load").then().statusCode(200);

        await().atMost(Duration.ofMinutes(2)).pollInterval(Duration.ofSeconds(1))
                .until(() -> !given().get("/stress/load").jsonPath().getBoolean("running"));
        JsonPath load = given().get("/stress/load").jsonPath();
        given().contentType(ContentType.JSON)
                .body("{\"failureRate\": 0, \"ackLossRate\": 0, \"extraLatencyMs\": 0}")
                .put("/stress/chaos").then().statusCode(200);

        await().atMost(Duration.ofMinutes(3)).pollInterval(Duration.ofSeconds(2))
                .conditionEvaluationListener(c -> {
                    if (c.getRemainingTimeInMS() < 3000) {
                        System.out.println("Report before timeout: " + report().prettify());
                    }
                })
                .until(() -> {
                    JsonPath r = report();
                    return r.getBoolean("drained")
                            && r.getLong("delivery.publishedButNotDelivered") == 0
                            && r.getLong("outbox.deadWithoutNotification") == 0;
                });

        JsonPath beforeRequeue = report();
        assertTrue(beforeRequeue.getLong("outbox.deadRows") > 0, "Poison events should have ended up DEAD");
        assertTrue(beforeRequeue.getLong("outbox.blockedBehindDead") > 0,
                "Later events of a poisoned order should be held back behind its DEAD event");

        given().post("/stress/dead/requeue").then().statusCode(200);
        await().atMost(Duration.ofMinutes(1)).pollInterval(Duration.ofSeconds(1))
                .until(() -> {
                    JsonPath r = report();
                    return r.getBoolean("drained") && r.getLong("outbox.deadRows") == 0
                            && r.getLong("delivery.publishedButNotDelivered") == 0;
                });

        JsonPath report = report();
        assertEquals("PASS", report.getString("verdict"), () -> "Report: " + report.prettify());
        assertEquals(0, load.getLong("errors"), () -> "Load run: " + load.prettify());
        assertTrue(load.getLong("committed") > 1000, () -> "Too little load generated: " + load.prettify());
        assertTrue(load.getLong("intentionalRollbacks") > 0, "No rollback was exercised");
        assertEquals(0, report.getLong("outbox.blockedBehindDead"));
        assertTrue(report.getLong("delivery.duplicatedEvents") > 0,
                "Lost acks should have caused at least one (tolerated) duplicate delivery");
        assertEquals(report.getLong("atomicity.orderMutations"), report.getLong("atomicity.orderOutboxRows"));
        assertEquals(report.getLong("atomicity.inventoryMutations"), report.getLong("atomicity.inventoryOutboxRows"));
        assertEquals(0, report.getLong("delivery.deliveredButUnknownToOutbox"));
        assertEquals(0, report.getLong("delivery.orderingViolations"));
    }

    private static JsonPath report() {
        return given().get("/stress/report").then().statusCode(200).extract().jsonPath();
    }
}
