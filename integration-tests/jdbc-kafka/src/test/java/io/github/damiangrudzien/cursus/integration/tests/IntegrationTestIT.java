package io.github.damiangrudzien.cursus.integration.tests;

import io.github.damiangrudzien.cursus.core.spi.OutboxEventPublisher;
import io.github.damiangrudzien.cursus.core.spi.OutboxRepository;
import io.github.damiangrudzien.cursus.jdbc.JdbcOutboxRepository;
import io.github.damiangrudzien.cursus.kafka.KafkaOutboxEventPublisher;
import io.quarkus.test.junit.QuarkusTest;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

/**
 * A real application picks one storage and one publisher: both deployment modules must be able to
 * augment the same application.
 */
@QuarkusTest
public class IntegrationTestIT {

    @Inject
    private OutboxRepository outboxRepository;

    @Inject
    private OutboxEventPublisher publisher;

    @Inject
    private TableExistsAtStartupProbe tableExistsAtStartupProbe;

    @Test
    void givenBothDeploymentModules_whenQuarkusStarts_thenBothExtensionsAreDetected() {
        assertInstanceOf(JdbcOutboxRepository.class, outboxRepository);
        assertInstanceOf(KafkaOutboxEventPublisher.class, publisher);
    }

    /** The table exists before even the earliest {@code StartupEvent} observer runs. */
    @Test
    void givenJdbcExtension_whenAppStarts_thenTableExistsBeforeAnyStartupEventObserverCanRun() {
        assertNull(tableExistsAtStartupProbe.getFailure());
        assertTrue(tableExistsAtStartupProbe.tableExisted());
    }
}
