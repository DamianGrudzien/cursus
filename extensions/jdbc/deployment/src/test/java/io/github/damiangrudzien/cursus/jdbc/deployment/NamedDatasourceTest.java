package io.github.damiangrudzien.cursus.jdbc.deployment;

import io.agroal.api.AgroalDataSource;
import io.github.damiangrudzien.cursus.core.model.OutboxEvent;
import io.github.damiangrudzien.cursus.core.service.OutboxService;
import io.github.damiangrudzien.cursus.core.spi.OutboxEventPublisher;
import io.quarkus.agroal.DataSource;
import io.quarkus.narayana.jta.QuarkusTransaction;
import io.quarkus.test.QuarkusUnitTest;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.jboss.shrinkwrap.api.ShrinkWrap;
import org.jboss.shrinkwrap.api.spec.JavaArchive;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * {@code quarkus.cursus.jdbc.datasource} pointing at a named datasource (PostgreSQL via Dev
 * Services, the default datasource left unconfigured): the table is created there, and
 * {@code OutboxService.publish()} writes there, in the caller's transaction.
 */
public class NamedDatasourceTest {

    @RegisterExtension
    static final QuarkusUnitTest test = new QuarkusUnitTest()
            .setArchiveProducer(() -> ShrinkWrap.create(JavaArchive.class).addClasses(StubPublisher.class))
            .overrideConfigKey("quarkus.datasource.devservices.enabled", "false")
            .overrideConfigKey("quarkus.datasource.orders.db-kind", "postgresql")
            .overrideConfigKey("quarkus.cursus.jdbc.datasource", "orders")
            .overrideConfigKey("quarkus.cursus.enabled", "false");

    @Inject
    @DataSource("orders")
    AgroalDataSource orders;

    @Inject
    OutboxService outbox;

    @Test
    void theOutboxLivesInTheNamedDatasource() throws Exception {
        QuarkusTransaction.requiringNew().run(() -> outbox.publish(OutboxEvent.builder()
                .id("named-1")
                .eventType("OrderCreated")
                .aggregateType("Order")
                .aggregateId("order-1")
                .payload("{}")
                .build()));

        try (Connection connection = orders.getConnection();
             PreparedStatement statement = connection.prepareStatement(
                     "SELECT status FROM outbox_events WHERE id = 'named-1'");
             ResultSet row = statement.executeQuery()) {
            row.next();
            assertEquals("PENDING", row.getString(1));
        }
    }

    /** No publisher module in this test; OutboxProcessor still needs a publisher bean. */
    @ApplicationScoped
    public static class StubPublisher implements OutboxEventPublisher {
        @Override
        public void publish(OutboxEvent event) {
        }
    }
}
