package io.github.damiangrudzien.outbox.core.service;

import io.github.damiangrudzien.outbox.core.config.OutboxConfig;
import io.github.damiangrudzien.outbox.core.model.OutboxEvent;
import io.github.damiangrudzien.outbox.core.model.OutboxEventStatus;
import io.github.damiangrudzien.outbox.core.monitoring.OutboxDeadEvent;
import io.github.damiangrudzien.outbox.core.monitoring.OutboxMetrics;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.smallrye.config.SmallRyeConfig;
import io.smallrye.config.SmallRyeConfigBuilder;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class OutboxProcessorTest {

    private MeterRegistry registry;
    private OutboxMetrics metrics;
    private OutboxConfig config;
    private OutboxRepositoryMock repository;
    private OutboxEventPublisherMock publisher;
    private List<OutboxDeadEvent> deadEvents;

    @BeforeEach
    void setUp() {
        registry = new SimpleMeterRegistry();
        metrics = new OutboxMetrics(registry);
        SmallRyeConfig smallRyeConfig = new SmallRyeConfigBuilder()
                .withMapping(OutboxConfig.class)
                .build();
        config = smallRyeConfig.getConfigMapping(OutboxConfig.class);
        repository = new OutboxRepositoryMock();
        publisher = new OutboxEventPublisherMock();
        deadEvents = new ArrayList<>();
    }

    private OutboxProcessor newProcessor() {
        return newProcessor(repository);
    }

    private OutboxProcessor newProcessor(OutboxRepositoryMock activeRepository) {
        OutboxProcessingTransactions transactions = new OutboxProcessingTransactions(
                activeRepository, config, metrics, InstanceMocks.getLockRecoverable());
        return new OutboxProcessor(publisher,
                config,
                metrics,
                InstanceMocks.getRecordingOutboxDeadEvent(deadEvents),
                InstanceMocks.getStaleLockRelease(),
                InstanceMocks.getStatsProviderUnsatisfied(),
                transactions);
    }

    @Test
    void givenPendingEvent_whenPublisherSucceeds_thenEventIsMarkedPublished() {
        repository.save(OutboxRepositoryMock.pendingEvent("A"));

        newProcessor().processOutbox();

        OutboxEvent updated = repository.get("A");
        assertThat(updated.getStatus()).isEqualTo(OutboxEventStatus.PUBLISHED);
        assertThat(updated.getPublishedAt()).isNotNull();
        assertThat(counter(OutboxMetrics.METRIC_PUBLISHED)).isEqualTo(1.0);
    }

    /**
     * Regression test for the bug where OutboxProcessor.processAsyncEvent() called
     * handlePublishFailure() itself on a synchronous publisher exception, AND the
     * mapEvents.forEach loop called it again after unwrapping the resulting failed future —
     * double-incrementing retryCount for a single real failure.
     */
    @Test
    void givenPendingEvent_whenPublisherFailsSynchronously_thenRetryCountIncrementsExactlyOnce() {
        repository.save(OutboxRepositoryMock.pendingEvent("A"));
        publisher.setMode(OutboxEventPublisherMock.Mode.FAIL_SYNC);

        newProcessor().processOutbox();

        OutboxEvent updated = repository.get("A");
        assertThat(updated.getStatus()).isEqualTo(OutboxEventStatus.FAILED);
        assertThat(updated.getRetryCount()).isEqualTo(1);
        assertThat(counter(OutboxMetrics.METRIC_FAILED)).isEqualTo(1.0);
    }

    @Test
    void givenPendingEvent_whenPublisherFailsAsynchronously_thenRetryCountIncrementsExactlyOnce() {
        repository.save(OutboxRepositoryMock.pendingEvent("A"));
        publisher.setMode(OutboxEventPublisherMock.Mode.FAIL_ASYNC);

        newProcessor().processOutbox();

        OutboxEvent updated = repository.get("A");
        assertThat(updated.getStatus()).isEqualTo(OutboxEventStatus.FAILED);
        assertThat(updated.getRetryCount()).isEqualTo(1);
    }

    @Test
    void givenFailedEventAtMaxAttempts_whenPublishFailsAgain_thenEventIsMarkedDeadAndNotifiedOnce() {
        OutboxEvent event = OutboxRepositoryMock.pendingEvent("A");
        event.markFailed("boom", Duration.ZERO);
        event.markFailed("boom", Duration.ZERO);
        event.markFailed("boom", Duration.ZERO);
        event.markFailed("boom", Duration.ZERO);
        // retryCount is now 4; default outbox.retry.max-attempts is 5, so one more failure kills it.
        repository.save(event);
        publisher.setMode(OutboxEventPublisherMock.Mode.FAIL_SYNC);

        newProcessor().processOutbox();

        OutboxEvent updated = repository.get("A");
        assertThat(updated.getStatus()).isEqualTo(OutboxEventStatus.DEAD);
        assertThat(updated.getRetryCount()).isEqualTo(5);
        assertThat(counter(OutboxMetrics.METRIC_DEAD)).isEqualTo(1.0);
        assertThat(deadEvents).hasSize(1);
        assertThat(deadEvents.get(0).getOutboxEvent().getId()).isEqualTo("A");
    }

    /**
     * With {@code outbox.retry.enabled=false}, {@code OutboxProcessor} never claims {@code FAILED}
     * events for another attempt (see {@code OutboxConfig.Retry.enabled()}'s Javadoc) — leaving a
     * failed event in {@code FAILED} would mean it's stuck forever with no automatic retry, no
     * DEAD monitoring, and (with the default {@code dead-blocks-aggregate} ordering) its aggregate
     * silently blocked. A single failure must go straight to DEAD instead.
     */
    @Test
    void givenRetryDisabled_whenPublishFails_thenEventGoesStraightToDeadInsteadOfStuckFailed() {
        SmallRyeConfig retryDisabledConfig = new SmallRyeConfigBuilder()
                .withMapping(OutboxConfig.class)
                .withDefaultValue("outbox.retry.enabled", "false")
                .build();
        OutboxConfig configWithRetryDisabled = retryDisabledConfig.getConfigMapping(OutboxConfig.class);

        OutboxProcessingTransactions transactions = new OutboxProcessingTransactions(
                repository, configWithRetryDisabled, metrics, InstanceMocks.getLockRecoverable());
        OutboxProcessor processor = new OutboxProcessor(publisher,
                configWithRetryDisabled,
                metrics,
                InstanceMocks.getRecordingOutboxDeadEvent(deadEvents),
                InstanceMocks.getStaleLockRelease(),
                InstanceMocks.getStatsProviderUnsatisfied(),
                transactions);

        repository.save(OutboxRepositoryMock.pendingEvent("A"));
        publisher.setMode(OutboxEventPublisherMock.Mode.FAIL_SYNC);

        processor.processOutbox();

        OutboxEvent updated = repository.get("A");
        assertThat(updated.getStatus()).isEqualTo(OutboxEventStatus.DEAD);
        assertThat(updated.getRetryCount()).isEqualTo(1);
        assertThat(counter(OutboxMetrics.METRIC_DEAD)).isEqualTo(1.0);
        assertThat(deadEvents).hasSize(1);
        assertThat(deadEvents.get(0).getOutboxEvent().getId()).isEqualTo("A");
    }

    /**
     * Regression test for the bug where notifyDead() (ERROR log, Micrometer counter, and
     * OutboxDeadEvent CDI event) fired even when the repository.update() call persisting that
     * same DEAD status subsequently failed — violating OutboxDeadEvent's documented guarantee
     * that an event is already durably DEAD in the database before any observer of it exists.
     * update() must run first; if it throws, notifyDead() must never run.
     */
    @Test
    void givenUpdateFailsWhileMarkingEventDead_thenDeadIsNeverNotified() {
        OutboxEvent event = OutboxRepositoryMock.pendingEvent("A");
        event.markFailed("boom", Duration.ZERO);
        event.markFailed("boom", Duration.ZERO);
        event.markFailed("boom", Duration.ZERO);
        event.markFailed("boom", Duration.ZERO);
        // retryCount is now 4; default outbox.retry.max-attempts is 5, so one more failure kills it.

        OutboxRepositoryMock poisonedRepository = new OutboxRepositoryMock() {
            @Override
            public void update(OutboxEvent e) {
                if (e.getStatus() == OutboxEventStatus.DEAD) {
                    throw new IllegalStateException("simulated persistence failure while marking DEAD");
                }
                super.update(e);
            }
        };
        poisonedRepository.save(event);
        publisher.setMode(OutboxEventPublisherMock.Mode.FAIL_SYNC);

        OutboxProcessor processor = newProcessor(poisonedRepository);

        processor.processOutbox();

        assertThat(deadEvents).isEmpty();
        assertThat(counter(OutboxMetrics.METRIC_DEAD)).isEqualTo(0.0);
    }

    /**
     * Regression test for the bug where an unexpected RuntimeException while finalizing one
     * event in the batch could propagate out of the whole processOutbox() loop instead of being
     * contained to that one event. Now that each event's outcome is persisted in its own
     * transaction via {@link OutboxProcessingTransactions#persist}, this also confirms that
     * isolation holds at the orchestration level even outside a real JTA container. Here, "B"
     * throws from repository.update() on its first (successful) write; "A" must still end up
     * PUBLISHED.
     */
    @Test
    void givenOneEventFailsUnexpectedlyDuringFinalization_thenOtherEventsInTheBatchAreStillCommitted() {
        OutboxRepositoryMock poisonedRepository = new OutboxRepositoryMock() {
            @Override
            public void update(OutboxEvent event) {
                if ("B".equals(event.getId())) {
                    throw new IllegalStateException("simulated bug while updating B");
                }
                super.update(event);
            }
        };
        poisonedRepository.save(OutboxRepositoryMock.pendingEvent("A"));
        poisonedRepository.save(OutboxRepositoryMock.pendingEvent("B"));

        OutboxProcessor processor = newProcessor(poisonedRepository);

        processor.processOutbox();

        assertThat(poisonedRepository.get("A").getStatus()).isEqualTo(OutboxEventStatus.PUBLISHED);
    }

    private double counter(String name) {
        Counter counter = registry.find(name).counter();
        return counter != null ? counter.count() : 0.0;
    }
}
