package io.github.damiangrudzien.cursus.stress;

import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.junit.QuarkusTest;

/** {@link StressScenarioCheck} against PostgreSQL storage (Dev Services) and RabbitMQ (Testcontainers). */
@QuarkusTest
@QuarkusTestResource(QuarkusTestResRabbitmq.class)
class StressScenarioIT extends StressScenarioCheck {
}
