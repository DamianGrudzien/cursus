package io.github.damiangrudzien.outbox.integration.tests;

import io.github.damiangrudzien.outbox.core.spi.OutboxEventPublisher;
import io.github.damiangrudzien.outbox.core.spi.OutboxRepository;
import io.github.damiangrudzien.outbox.jdbc.JdbcOutboxRepository;
import io.github.damiangrudzien.outbox.kafka.KafkaOutboxEventPublisher;
import io.quarkus.test.junit.QuarkusTest;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

/**
 * A real consumer never depends on a single storage/publisher module in isolation — it always
 * picks one of each. This module has no jandex-maven-plugin: it only proves that
 * quarkus-outbox-jdbc-deployment and quarkus-outbox-kafka-deployment can both augment the same
 * application at once and that Arc discovers both external beans correctly.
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

    /**
     * Regression test for a startup race: the outbox table used to be
     * created by a plain {@code @Observes StartupEvent} bean, which could run after Quarkus
     * Scheduler's own {@code @Observes @Priority(PLATFORM_BEFORE) StartupEvent} listener had
     * already started firing {@code @Scheduled} jobs. Table creation now happens in a
     * {@code @Record(RUNTIME_INIT)} build step that completes before {@code StartupEvent} is
     * fired at all (see {@code JdbcOutboxRecorder} / {@code QuarkusJdbcBuildSteps}), so it must
     * already exist by the time even the earliest-priority observer runs.
     */
    @Test
    void givenJdbcExtension_whenAppStarts_thenTableExistsBeforeAnyStartupEventObserverCanRun() {
        assertNull(tableExistsAtStartupProbe.getFailure());
        assertTrue(tableExistsAtStartupProbe.tableExisted());
    }
}
