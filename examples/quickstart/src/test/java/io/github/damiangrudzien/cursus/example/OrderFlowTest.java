package io.github.damiangrudzien.cursus.example;

import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.narayana.jta.QuarkusTransaction;
import io.restassured.http.ContentType;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static io.restassured.RestAssured.given;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;

/** The whole flow on Dev Services: order created over HTTP, event through Kafka, order shipped. */
@QuarkusTest
class OrderFlowTest {

    @Test
    void anOrderGetsShipped() {
        long orderId = given().contentType(ContentType.JSON)
                .body("""
                        {"customer":"Ada","total":42.00}""")
                .when().post("/orders")
                .then().statusCode(201)
                .extract().jsonPath().getLong("id");

        await().atMost(Duration.ofSeconds(30)).pollInSameThread().until(() -> shipments(orderId) == 1);
        assertEquals(1, shipments(orderId));
    }

    private static long shipments(long orderId) {
        return QuarkusTransaction.requiringNew().call(() -> Shipment.count("orderId", orderId));
    }
}
