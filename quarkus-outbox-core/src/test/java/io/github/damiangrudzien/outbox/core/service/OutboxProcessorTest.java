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

    // -------------------------------------------------------------------------
    // Drain loop (outbox.polling.drain-max-duration)
    // -------------------------------------------------------------------------

    /**
     * A real repository never returns two events of one aggregate in the same
     * claim, so a backlog concentrated on one aggregate used to drain at one event per polling
     * interval. {@link OneEventPerClaimRepository} reproduces that cap; one scheduled run must now
     * keep claiming until the backlog is empty.
     */
    @Test
    void givenBacklogCappedAtOneEventPerClaim_whenProcessOutboxRuns_thenOneRunDrainsAllOfIt() {
        OneEventPerClaimRepository cappedRepository = new OneEventPerClaimRepository();
        for (String id : List.of("A", "B", "C", "D", "E")) {
            cappedRepository.save(OutboxRepositoryMock.pendingEvent(id));
        }

        newProcessor(cappedRepository).processOutbox();

        for (String id : List.of("A", "B", "C", "D", "E")) {
            assertThat(cappedRepository.get(id).getStatus()).isEqualTo(OutboxEventStatus.PUBLISHED);
        }
        // 5 non-empty claims, then the empty one that ends the loop.
        assertThat(cappedRepository.claims).isEqualTo(6);
        assertThat(counter(OutboxMetrics.METRIC_PUBLISHED)).isEqualTo(5.0);
        assertThat(registry.find(OutboxMetrics.METRIC_DRAIN_ITERATIONS).summary().max()).isEqualTo(6.0);
    }

    @Test
    void givenDrainDisabled_whenProcessOutboxRuns_thenExactlyOneCycleRuns() {
        config = configWith("outbox.polling.drain-max-duration", "PT0S");
        OneEventPerClaimRepository cappedRepository = new OneEventPerClaimRepository();
        cappedRepository.save(OutboxRepositoryMock.pendingEvent("A"));
        cappedRepository.save(OutboxRepositoryMock.pendingEvent("B"));

        newProcessor(cappedRepository).processOutbox();

        assertThat(cappedRepository.claims).isEqualTo(1);
        assertThat(cappedRepository.get("A").getStatus()).isEqualTo(OutboxEventStatus.PUBLISHED);
        assertThat(cappedRepository.get("B").getStatus()).isEqualTo(OutboxEventStatus.PENDING);
    }

    /**
     * With a broker down, draining must not churn through every aggregate's head event in one
     * run, turning each of them FAILED — the first failed cycle ends the run.
     */
    @Test
    void givenPublishFails_whenProcessOutboxRuns_thenDrainStopsAfterTheFailedCycle() {
        OneEventPerClaimRepository cappedRepository = new OneEventPerClaimRepository();
        cappedRepository.save(OutboxRepositoryMock.pendingEvent("A"));
        cappedRepository.save(OutboxRepositoryMock.pendingEvent("B"));
        publisher.setMode(OutboxEventPublisherMock.Mode.FAIL_ASYNC);

        newProcessor(cappedRepository).processOutbox();

        assertThat(cappedRepository.claims).isEqualTo(1);
        assertThat(cappedRepository.get("A").getStatus()).isEqualTo(OutboxEventStatus.FAILED);
        assertThat(cappedRepository.get("B").getStatus()).isEqualTo(OutboxEventStatus.PENDING);
    }

    @Test
    void givenEndlessBacklog_whenProcessOutboxRuns_thenDrainStopsAtItsTimeBudget() {
        config = configWith("outbox.polling.drain-max-duration", "PT0.2S");
        OutboxRepositoryMock endlessRepository = new OneEventPerClaimRepository() {
            @Override
            public List<OutboxEvent> findPendingEvents(int batchSize) {
                save(OutboxRepositoryMock.pendingEvent("E" + claims));
                return super.findPendingEvents(batchSize);
            }
        };

        long start = System.nanoTime();
        newProcessor(endlessRepository).processOutbox();
        Duration elapsed = Duration.ofNanos(System.nanoTime() - start);

        assertThat(((OneEventPerClaimRepository) endlessRepository).claims).isGreaterThan(1);
        assertThat(elapsed).isLessThan(Duration.ofSeconds(5));
    }

    @Test
    void givenShutdownStarted_whenProcessOutboxRuns_thenNoFollowUpCycleRuns() {
        OneEventPerClaimRepository cappedRepository = new OneEventPerClaimRepository();
        cappedRepository.save(OutboxRepositoryMock.pendingEvent("A"));
        cappedRepository.save(OutboxRepositoryMock.pendingEvent("B"));
        OutboxProcessor processor = newProcessor(cappedRepository);

        processor.shutdown();
        processor.processOutbox();

        assertThat(cappedRepository.claims).isEqualTo(1);
        assertThat(cappedRepository.get("B").getStatus()).isEqualTo(OutboxEventStatus.PENDING);
    }

    // -------------------------------------------------------------------------
    // Batched persistence of PUBLISHED outcomes
    // -------------------------------------------------------------------------

    @Test
    void givenSeveralEventsPublished_thenTheirStatusIsPersistedInOneUpdateAllCall() {
        List<List<OutboxEvent>> updateAllCalls = new ArrayList<>();
        OutboxRepositoryMock recordingRepository = new OutboxRepositoryMock() {
            @Override
            public void updateAll(List<OutboxEvent> events) {
                updateAllCalls.add(List.copyOf(events));
                super.updateAll(events);
            }
        };
        recordingRepository.save(OutboxRepositoryMock.pendingEvent("A"));
        recordingRepository.save(OutboxRepositoryMock.pendingEvent("B"));
        recordingRepository.save(OutboxRepositoryMock.pendingEvent("C"));

        newProcessor(recordingRepository).processOutbox();

        assertThat(updateAllCalls).hasSize(1);
        assertThat(updateAllCalls.get(0)).extracting(OutboxEvent::getId)
                .containsExactlyInAnyOrder("A", "B", "C");
        assertThat(counter(OutboxMetrics.METRIC_PUBLISHED)).isEqualTo(3.0);
    }

    /**
     * If the shared PUBLISHED transaction fails, every event must still be persisted through the
     * per-event fallback — and, since the cycle wasn't clean, the drain loop must not go on.
     */
    @Test
    void givenBatchPersistFails_thenEachEventIsPersistedIndividuallyAndDrainStops() {
        OneEventPerClaimRepository failingBatchRepository = new OneEventPerClaimRepository() {
            @Override
            public void updateAll(List<OutboxEvent> events) {
                throw new IllegalStateException("simulated batch persistence failure");
            }
        };
        failingBatchRepository.save(OutboxRepositoryMock.pendingEvent("A"));
        failingBatchRepository.save(OutboxRepositoryMock.pendingEvent("B"));

        newProcessor(failingBatchRepository).processOutbox();

        assertThat(failingBatchRepository.get("A").getStatus()).isEqualTo(OutboxEventStatus.PUBLISHED);
        assertThat(failingBatchRepository.claims).isEqualTo(1);
        assertThat(counter(OutboxMetrics.METRIC_PUBLISHED)).isEqualTo(1.0);
    }

    /**
     * Mimics the real repositories' per-aggregate cap (never two events of one aggregate per
     * claim) in its simplest form — at most one event per claim — and counts claims.
     */
    private static class OneEventPerClaimRepository extends OutboxRepositoryMock {
        int claims;

        @Override
        public List<OutboxEvent> findPendingEvents(int batchSize) {
            claims++;
            return super.findPendingEvents(Math.min(batchSize, 1));
        }
    }

    private static OutboxConfig configWith(String key, String value) {
        return new SmallRyeConfigBuilder()
                .withMapping(OutboxConfig.class)
                .withDefaultValue(key, value)
                .build()
                .getConfigMapping(OutboxConfig.class);
    }

    private double counter(String name) {
        Counter counter = registry.find(name).counter();
        return counter != null ? counter.count() : 0.0;
    }
}
