package io.github.damiangrudzien.cursus.core.internal;

import io.github.damiangrudzien.cursus.core.config.OutboxConfig;
import io.github.damiangrudzien.cursus.core.internal.tracing.OutboxTracing;
import io.github.damiangrudzien.cursus.core.model.OutboxEvent;
import io.github.damiangrudzien.cursus.core.model.OutboxEventStatus;
import io.github.damiangrudzien.cursus.core.monitoring.OutboxDeadEvent;
import io.github.damiangrudzien.cursus.core.service.InstanceMocks;
import io.github.damiangrudzien.cursus.core.service.OutboxEventPublisherMock;
import io.github.damiangrudzien.cursus.core.service.OutboxRepositoryMock;
import io.github.damiangrudzien.cursus.core.service.ReversingPayloadTransformer;
import io.github.damiangrudzien.cursus.core.spi.OutboxEventPublisher;
import io.github.damiangrudzien.cursus.core.spi.OutboxPersistenceException;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.smallrye.config.SmallRyeConfig;
import io.smallrye.config.SmallRyeConfigBuilder;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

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
                transactions,
                InstanceMocks.of(null));
    }

    @Test
    void givenTracing_whenPublishing_thenThePublisherGetsTheSendSpansEventAndTheSpanEndsWithTheOutcome() {
        repository.save(OutboxRepositoryMock.pendingEvent("A"));
        List<Throwable> ended = new ArrayList<>();
        OutboxTracing tracing = new OutboxTracing() {
            @Override
            public OutboxEvent capture(OutboxEvent event) {
                return event;
            }

            @Override
            public Send startSend(OutboxEvent event) {
                OutboxEvent traced = OutboxEvent.builder().id(event.getId()).eventType(event.getEventType())
                        .aggregateType(event.getAggregateType()).aggregateId(event.getAggregateId())
                        .payload(event.getPayload()).headers(Map.of("traceparent", "send-span")).build();
                return new Send() {
                    @Override
                    public OutboxEvent event() {
                        return traced;
                    }

                    @Override
                    public void end(Throwable failure) {
                        ended.add(failure);
                    }
                };
            }
        };
        OutboxProcessingTransactions transactions = new OutboxProcessingTransactions(
                repository, config, metrics, InstanceMocks.getLockRecoverable());
        new OutboxProcessor(publisher, config, metrics, InstanceMocks.getRecordingOutboxDeadEvent(deadEvents),
                InstanceMocks.getStaleLockRelease(), InstanceMocks.getStatsProviderUnsatisfied(), transactions,
                InstanceMocks.of(null), tracing).processOutbox();

        assertThat(publisher.getPublishAttempts()).singleElement()
                .satisfies(sent -> assertThat(sent.getHeaders()).containsEntry("traceparent", "send-span"));
        assertThat(ended).containsExactly((Throwable) null);
        assertThat(repository.get("A").getStatus()).isEqualTo(OutboxEventStatus.PUBLISHED);
        assertThat(repository.get("A").getHeaders()).doesNotContainKey("traceparent");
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
     * handlePublishFailure() itself on a synchronous publisher exception, AND awaiting the
     * resulting failed future called it again — double-incrementing retryCount for a single real
     * failure.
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

    /**
     * Published without its headers, the event could go to another topic (no _outbox_topic) and
     * reach consumers without the headers they rely on - it fails instead, and is retried.
     */
    @Test
    void givenEventWhoseStoredHeadersAreUnreadable_whenProcessing_thenItFailsWithoutBeingPublished() {
        repository.save(OutboxEvent.builder()
                .id("A")
                .eventType("OrderCreated")
                .aggregateType("Order")
                .aggregateId("order-1")
                .payload("{}")
                .headers(Map.of(OutboxHeadersSerializer.UNREADABLE_HEADERS, "true"))
                .build());

        newProcessor().processOutbox();

        assertThat(publisher.getPublishAttempts()).isEmpty();
        OutboxEvent updated = repository.get("A");
        assertThat(updated.getStatus()).isEqualTo(OutboxEventStatus.FAILED);
        assertThat(updated.getLastError()).contains("not a valid JSON object");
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
        int maxAttempts = config.retry().maxAttempts();
        for (int i = 1; i < maxAttempts; i++) {
            event.markFailed("boom", Duration.ZERO);
        }
        // retryCount is now max-attempts - 1, so one more failure kills it.
        repository.save(event);
        publisher.setMode(OutboxEventPublisherMock.Mode.FAIL_SYNC);

        newProcessor().processOutbox();

        OutboxEvent updated = repository.get("A");
        assertThat(updated.getStatus()).isEqualTo(OutboxEventStatus.DEAD);
        assertThat(updated.getRetryCount()).isEqualTo(maxAttempts);
        assertThat(counter(OutboxMetrics.METRIC_DEAD)).isEqualTo(1.0);
        assertThat(deadEvents).hasSize(1);
        assertThat(deadEvents.get(0).getOutboxEvent().getId()).isEqualTo("A");
    }

    /**
     * With {@code quarkus.cursus.retry.enabled=false}, {@code OutboxProcessor} never claims {@code FAILED}
     * events for another attempt (see {@code OutboxConfig.Retry.enabled()}'s Javadoc) — leaving a
     * failed event in {@code FAILED} would mean it's stuck forever with no automatic retry, no
     * DEAD monitoring, and (with the default {@code dead-blocks-aggregate} ordering) its aggregate
     * silently blocked. A single failure must go straight to DEAD instead.
     */
    @Test
    void givenRetryDisabled_whenPublishFails_thenEventGoesStraightToDeadInsteadOfStuckFailed() {
        SmallRyeConfig retryDisabledConfig = new SmallRyeConfigBuilder()
                .withMapping(OutboxConfig.class)
                .withDefaultValue("quarkus.cursus.retry.enabled", "false")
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
                transactions,
                InstanceMocks.of(null));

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
        for (int i = 1; i < config.retry().maxAttempts(); i++) {
            event.markFailed("boom", Duration.ZERO);
        }
        // retryCount is now max-attempts - 1, so one more failure kills it.
        boolean[] deadWriteAttempted = {false};

        OutboxRepositoryMock poisonedRepository = new OutboxRepositoryMock() {
            @Override
            public void update(OutboxEvent e) {
                if (e.getStatus() == OutboxEventStatus.DEAD) {
                    deadWriteAttempted[0] = true;
                    throw new IllegalStateException("simulated persistence failure while marking DEAD");
                }
                super.update(e);
            }
        };
        poisonedRepository.save(event);
        publisher.setMode(OutboxEventPublisherMock.Mode.FAIL_SYNC);

        OutboxProcessor processor = newProcessor(poisonedRepository);

        processor.processOutbox();

        assertThat(deadWriteAttempted[0]).as("the event must have reached DEAD").isTrue();
        assertThat(deadEvents).isEmpty();
        assertThat(counter(OutboxMetrics.METRIC_DEAD)).isEqualTo(0.0);
    }

    /**
     * A timed-out attempt has no exception message of its own (the JDK's TimeoutException has
     * none): the event must still record why, and going DEAD that way must still be reported -
     * a null lastError used to make the MDC throw before the ERROR log, the counter and the CDI
     * event.
     */
    @Test
    void givenAttemptsThatTimeOut_whenTheLastOneDoes_thenTheDeadEventIsReportedWithAReason() {
        config = new SmallRyeConfigBuilder()
                .withMapping(OutboxConfig.class)
                .withDefaultValue("quarkus.cursus.publish.timeout", "PT0.3S")
                .withDefaultValue("quarkus.cursus.retry.max-attempts", "1")
                .build()
                .getConfigMapping(OutboxConfig.class);
        ChainRepository chainRepository = new ChainRepository();
        seedChain(chainRepository, "A", 1);
        RecordingPublisher recordingPublisher = new RecordingPublisher();
        recordingPublisher.hanging.add("A1");

        newProcessor(chainRepository, recordingPublisher).processOutbox();

        OutboxEvent dead = chainRepository.get("A1");
        assertThat(dead.getStatus()).isEqualTo(OutboxEventStatus.DEAD);
        assertThat(dead.getLastError()).contains("publish budget", "PT0.3S");
        assertThat(counter(OutboxMetrics.METRIC_DEAD)).isEqualTo(1.0);
        assertThat(deadEvents).extracting(e -> e.getOutboxEvent().getId()).containsExactly("A1");
    }

    @Test
    void givenAnExceptionWithoutAMessage_thenTheFailureMessageIsItsType() {
        assertThat(OutboxProcessor.failureMessage(new NullPointerException()))
                .isEqualTo("java.lang.NullPointerException");
        assertThat(OutboxProcessor.failureMessage(new IllegalStateException("boom"))).isEqualTo("boom");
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
    // Drain loop (quarkus.cursus.polling.drain-max-duration)
    // -------------------------------------------------------------------------

    /**
     * Draining: a real repository never returns two events of one aggregate in the same claim
     * (without chains), so a backlog concentrated on one aggregate used to drain at one event per polling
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
        config = configWith("quarkus.cursus.polling.drain-max-duration", "PT0S");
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
        config = configWith("quarkus.cursus.polling.drain-max-duration", "PT0.2S");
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

    /**
     * A run the scheduler starts after shutdown began claims nothing: its claims would come after
     * the leases were released, and outlive the instance.
     */
    @Test
    void givenShutdownStarted_whenProcessOutboxRuns_thenNothingIsClaimed() {
        OneEventPerClaimRepository cappedRepository = new OneEventPerClaimRepository();
        cappedRepository.save(OutboxRepositoryMock.pendingEvent("A"));
        cappedRepository.save(OutboxRepositoryMock.pendingEvent("B"));
        OutboxProcessor processor = newProcessor(cappedRepository);

        processor.shutdown();
        processor.processOutbox();

        assertThat(cappedRepository.claims).isZero();
        assertThat(cappedRepository.get("A").getStatus()).isEqualTo(OutboxEventStatus.PENDING);
        assertThat(cappedRepository.get("B").getStatus()).isEqualTo(OutboxEventStatus.PENDING);
    }

    /**
     * Shutdown waits for the run in progress before it releases the leases: releasing first let
     * that run's claims and outcome writes race the release and the storage shutting down.
     */
    @Test
    void givenARunInProgress_whenShutdownStarts_thenItWaitsForTheRunBeforeReleasingTheLeases() throws Exception {
        repository.save(OutboxRepositoryMock.pendingEvent("A"));
        CountDownLatch sending = new CountDownLatch(1);
        CountDownLatch finishSend = new CountDownLatch(1);
        List<String> order = Collections.synchronizedList(new ArrayList<>());
        publisher = new OutboxEventPublisherMock() {
            @Override
            public CompletableFuture<Void> publishAsync(OutboxEvent event) {
                sending.countDown();
                try {
                    finishSend.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                order.add("sent");
                return CompletableFuture.completedFuture(null);
            }
        };
        OutboxProcessor processor = newProcessor();
        Thread run = new Thread(processor::processOutbox);
        run.start();
        sending.await();

        Thread shutdown = new Thread(() -> {
            processor.shutdown();
            order.add("shutdown done");
        });
        shutdown.start();
        Thread.sleep(200);
        assertThat(shutdown.isAlive()).as("shutdown must wait for the run in progress").isTrue();

        finishSend.countDown();
        run.join(5000);
        shutdown.join(5000);

        assertThat(order).containsExactly("sent", "shutdown done");
        assertThat(repository.get("A").getStatus()).isEqualTo(OutboxEventStatus.PUBLISHED);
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

    // -------------------------------------------------------------------------
    // Chains (quarkus.cursus.ordering.max-events-per-aggregate > 1)
    // -------------------------------------------------------------------------

    @Test
    void givenChainsOfTwoAggregates_whenAllSucceed_thenEachChainIsPublishedInOrderOneEventPerRound() {
        config = configWith("quarkus.cursus.ordering.max-events-per-aggregate", "5");
        ChainRepository chainRepository = new ChainRepository();
        seedChain(chainRepository, "A", 3);
        seedChain(chainRepository, "B", 2);
        RecordingPublisher recordingPublisher = new RecordingPublisher();

        newProcessor(chainRepository, recordingPublisher).processOutbox();

        // Round-by-round: every chain's n-th event goes out before any chain's (n+1)-th, and
        // within one aggregate strictly in claim order. Firing everything at once (pipelining)
        // would show up here as A1, A2, A3, B1, B2.
        assertThat(recordingPublisher.handedOff).containsExactly("A1", "B1", "A2", "B2", "A3");
        for (String id : List.of("A1", "A2", "A3", "B1", "B2")) {
            assertThat(chainRepository.get(id).getStatus()).isEqualTo(OutboxEventStatus.PUBLISHED);
        }
    }

    /**
     * The core ordering rule for chains: once an event fails, nothing after it in its chain may be
     * handed to the publisher in this cycle — those events go back to PENDING untouched (no retry
     * counted), while the failed one is FAILED as usual and keeps blocking its aggregate.
     */
    @Test
    void givenChainEventFails_thenEarlierArePublishedItIsFailedAndLaterAreReleasedNeverSent() {
        config = configWith("quarkus.cursus.ordering.max-events-per-aggregate", "5");
        ChainRepository chainRepository = new ChainRepository();
        seedChain(chainRepository, "A", 5);
        seedChain(chainRepository, "B", 3);
        RecordingPublisher recordingPublisher = new RecordingPublisher();
        recordingPublisher.failing.add("A2");

        newProcessor(chainRepository, recordingPublisher).processOutbox();

        assertThat(chainRepository.get("A1").getStatus()).isEqualTo(OutboxEventStatus.PUBLISHED);
        assertThat(chainRepository.get("A2").getStatus()).isEqualTo(OutboxEventStatus.FAILED);
        assertThat(chainRepository.get("A2").getRetryCount()).isEqualTo(1);
        for (String id : List.of("A3", "A4", "A5")) {
            assertThat(chainRepository.get(id).getStatus()).isEqualTo(OutboxEventStatus.PENDING);
            assertThat(chainRepository.get(id).getRetryCount()).isZero();
        }
        assertThat(recordingPublisher.handedOff).doesNotContain("A3", "A4", "A5");
        // Another aggregate's chain is unaffected by A's failure.
        for (String id : List.of("B1", "B2", "B3")) {
            assertThat(chainRepository.get(id).getStatus()).isEqualTo(OutboxEventStatus.PUBLISHED);
        }
        assertThat(counter(OutboxMetrics.METRIC_CHAIN_RELEASED)).isEqualTo(3.0);
    }

    @Test
    void givenChainEventGoesDead_thenItIsNotifiedAfterPersistingAndTheTailIsReleased() {
        config = new SmallRyeConfigBuilder()
                .withMapping(OutboxConfig.class)
                .withDefaultValue("quarkus.cursus.ordering.max-events-per-aggregate", "5")
                .withDefaultValue("quarkus.cursus.retry.enabled", "false")
                .build()
                .getConfigMapping(OutboxConfig.class);
        ChainRepository chainRepository = new ChainRepository();
        seedChain(chainRepository, "A", 3);
        RecordingPublisher recordingPublisher = new RecordingPublisher();
        recordingPublisher.failing.add("A2");

        newProcessor(chainRepository, recordingPublisher).processOutbox();

        assertThat(chainRepository.get("A2").getStatus()).isEqualTo(OutboxEventStatus.DEAD);
        assertThat(deadEvents).extracting(dead -> dead.getOutboxEvent().getId()).containsExactly("A2");
        assertThat(chainRepository.get("A3").getStatus()).isEqualTo(OutboxEventStatus.PENDING);
    }

    /**
     * A timed-out event's outcome is unknown (it may still reach the broker), so it must be
     * failed, not released — releasing it could let its own tail overtake it on the next claim.
     */
    @Test
    void givenChainEventTimesOut_thenItIsFailedAndTheTailIsReleased() {
        config = new SmallRyeConfigBuilder()
                .withMapping(OutboxConfig.class)
                .withDefaultValue("quarkus.cursus.ordering.max-events-per-aggregate", "5")
                .withDefaultValue("quarkus.cursus.publish.timeout", "PT1S")
                .build()
                .getConfigMapping(OutboxConfig.class);
        ChainRepository chainRepository = new ChainRepository();
        seedChain(chainRepository, "A", 3);
        RecordingPublisher recordingPublisher = new RecordingPublisher();
        recordingPublisher.hanging.add("A2");

        newProcessor(chainRepository, recordingPublisher).processOutbox();

        assertThat(chainRepository.get("A1").getStatus()).isEqualTo(OutboxEventStatus.PUBLISHED);
        assertThat(chainRepository.get("A2").getStatus()).isEqualTo(OutboxEventStatus.FAILED);
        assertThat(chainRepository.get("A3").getStatus()).isEqualTo(OutboxEventStatus.PENDING);
        assertThat(recordingPublisher.handedOff).doesNotContain("A3");
    }

    /**
     * The deadline bounds waiting, not outcomes already known: an event acked while an earlier
     * one of the same round used up the budget was delivered, and failing it would send it again.
     */
    @Test
    void givenOneSendHangsPastTheDeadline_thenAnAlreadyAckedSendOfTheRoundIsStillPublished() {
        config = new SmallRyeConfigBuilder()
                .withMapping(OutboxConfig.class)
                .withDefaultValue("quarkus.cursus.publish.timeout", "PT1S")
                .build()
                .getConfigMapping(OutboxConfig.class);
        ChainRepository chainRepository = new ChainRepository();
        seedChain(chainRepository, "A", 1);
        seedChain(chainRepository, "B", 1);
        RecordingPublisher recordingPublisher = new RecordingPublisher();
        recordingPublisher.hanging.add("A1");

        newProcessor(chainRepository, recordingPublisher).processOutbox();

        assertThat(recordingPublisher.handedOff).containsExactly("A1", "B1");
        assertThat(chainRepository.get("A1").getStatus()).isEqualTo(OutboxEventStatus.FAILED);
        assertThat(chainRepository.get("B1").getStatus()).isEqualTo(OutboxEventStatus.PUBLISHED);
    }

    /**
     * A hand-off that blocks - a publisher implementing only the synchronous publish(), or Kafka's
     * send() waiting for metadata of an unreachable broker - must not let one round run on past
     * the deadline: chains not handed off by then are released without an attempt, instead of
     * holding their leases until another instance reclaims them. The sends that did complete
     * count as published, although the deadline had passed by the time they were awaited.
     */
    @Test
    void givenHandOffsThatBlock_whenTheDeadlinePassesMidRound_thenTheRestOfTheRoundIsReleasedUnsent() {
        config = new SmallRyeConfigBuilder()
                .withMapping(OutboxConfig.class)
                .withDefaultValue("quarkus.cursus.publish.timeout", "PT1S")
                .build()
                .getConfigMapping(OutboxConfig.class);
        ChainRepository chainRepository = new ChainRepository();
        seedChain(chainRepository, "A", 1);
        seedChain(chainRepository, "B", 1);
        seedChain(chainRepository, "C", 1);
        List<String> handedOff = new ArrayList<>();
        OutboxEventPublisher blockingHandOff = event -> { // synchronous only: the default publishAsync blocks
            handedOff.add(event.getId());
            try {
                Thread.sleep(600);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
        };

        newProcessor(chainRepository, blockingHandOff).processOutbox();

        assertThat(handedOff).containsExactly("A1", "B1");
        assertThat(chainRepository.get("A1").getStatus()).isEqualTo(OutboxEventStatus.PUBLISHED);
        assertThat(chainRepository.get("B1").getStatus()).isEqualTo(OutboxEventStatus.PUBLISHED);
        assertThat(chainRepository.get("C1").getStatus()).isEqualTo(OutboxEventStatus.PENDING);
        assertThat(chainRepository.get("C1").getRetryCount()).isZero();
    }

    @Test
    void givenFailures_whenComputingTheRetryDelay_thenItDoublesUpToTheCap() {
        Duration base = Duration.ofMinutes(1);
        Duration max = Duration.ofMinutes(15);

        assertThat(OutboxProcessor.retryDelay(0, base, max)).isEqualTo(Duration.ofMinutes(1));
        assertThat(OutboxProcessor.retryDelay(1, base, max)).isEqualTo(Duration.ofMinutes(2));
        assertThat(OutboxProcessor.retryDelay(3, base, max)).isEqualTo(Duration.ofMinutes(8));
        assertThat(OutboxProcessor.retryDelay(4, base, max)).isEqualTo(max);
        assertThat(OutboxProcessor.retryDelay(Integer.MAX_VALUE, base, max)).isEqualTo(max);
        assertThat(OutboxProcessor.retryDelay(5, base, base)).isEqualTo(base);
    }

    @Test
    void givenAnEventFailingAgainAndAgain_whenItFails_thenTheBackoffIsCappedAtMaxDelay() {
        config = new SmallRyeConfigBuilder()
                .withMapping(OutboxConfig.class)
                .withDefaultValue("quarkus.cursus.retry.base-delay", "PT1M")
                .withDefaultValue("quarkus.cursus.retry.max-delay", "PT5M")
                .build()
                .getConfigMapping(OutboxConfig.class);
        ChainRepository chainRepository = new ChainRepository();
        seedChain(chainRepository, "A", 1);
        for (int i = 0; i < 4; i++) {
            chainRepository.get("A1").markFailed("earlier failure", Duration.ZERO);
        }
        chainRepository.get("A1").resetToPending();
        RecordingPublisher recordingPublisher = new RecordingPublisher();
        recordingPublisher.failing.add("A1");

        Instant before = Instant.now();
        newProcessor(chainRepository, recordingPublisher).processOutbox();

        OutboxEvent failed = chainRepository.get("A1");
        assertThat(failed.getStatus()).isEqualTo(OutboxEventStatus.FAILED);
        assertThat(failed.getRetryCount()).isEqualTo(5);
        // uncapped it would be 1 min * 2^4 = 16 min
        assertThat(failed.getNextRetryAt()).isBetween(before.plus(Duration.ofMinutes(5)),
                Instant.now().plus(Duration.ofMinutes(5)));
    }

    @Test
    void givenShutdownStarted_whenTheSchedulerFiresAgain_thenNothingIsHandedOffAndTheChainStaysPending() {
        config = configWith("quarkus.cursus.ordering.max-events-per-aggregate", "5");
        ChainRepository chainRepository = new ChainRepository();
        seedChain(chainRepository, "A", 3);
        RecordingPublisher recordingPublisher = new RecordingPublisher();
        OutboxProcessor processor = newProcessor(chainRepository, recordingPublisher);

        processor.shutdown();
        processor.processOutbox();

        assertThat(recordingPublisher.handedOff).isEmpty();
        for (String id : List.of("A1", "A2", "A3")) {
            assertThat(chainRepository.get(id).getStatus()).isEqualTo(OutboxEventStatus.PENDING);
        }
    }

    /**
     * A failure on one aggregate must not stop the drain loop for the others: A1 fails (and,
     * with retries off, goes DEAD, blocking A), B keeps being claimed one event per cycle and is
     * fully published within the same scheduled run. Before, the first failed cycle ended the
     * run and B2/B3 waited for the next tick.
     */
    @Test
    void givenOneAggregateFails_whenOthersStillPublish_thenDrainingContinuesForThem() {
        config = new SmallRyeConfigBuilder()
                .withMapping(OutboxConfig.class)
                .withDefaultValue("quarkus.cursus.retry.enabled", "false")
                // One event per aggregate per claim, so B needs a cycle per event.
                .withDefaultValue("quarkus.cursus.ordering.max-events-per-aggregate", "1")
                .build()
                .getConfigMapping(OutboxConfig.class);
        ChainRepository chainRepository = new ChainRepository();
        seedChain(chainRepository, "A", 1);
        seedChain(chainRepository, "B", 3);
        RecordingPublisher recordingPublisher = new RecordingPublisher();
        recordingPublisher.failing.add("A1");

        newProcessor(chainRepository, recordingPublisher).processOutbox();

        assertThat(chainRepository.get("A1").getStatus()).isEqualTo(OutboxEventStatus.DEAD);
        for (String id : List.of("B1", "B2", "B3")) {
            assertThat(chainRepository.get(id).getStatus()).isEqualTo(OutboxEventStatus.PUBLISHED);
        }
        // A1+B1, B2, B3, then the empty claim that ends the run.
        assertThat(chainRepository.claims).isEqualTo(4);
    }

    /** A custom repository that doesn't override the chain claim still works (chains of one). */
    @Test
    void givenRepositoryWithoutChainSupport_whenChainsConfigured_thenItFallsBackToOnePerClaim() {
        config = configWith("quarkus.cursus.ordering.max-events-per-aggregate", "5");
        OneEventPerClaimRepository cappedRepository = new OneEventPerClaimRepository();
        seedChain(cappedRepository, "A", 3);

        newProcessor(cappedRepository).processOutbox();

        for (String id : List.of("A1", "A2", "A3")) {
            assertThat(cappedRepository.get(id).getStatus()).isEqualTo(OutboxEventStatus.PUBLISHED);
        }
    }

    private OutboxProcessor newProcessor(OutboxRepositoryMock activeRepository,
                                         OutboxEventPublisher activePublisher) {
        OutboxProcessingTransactions transactions = new OutboxProcessingTransactions(
                activeRepository, config, metrics, InstanceMocks.getLockRecoverable());
        return new OutboxProcessor(activePublisher,
                config,
                metrics,
                InstanceMocks.getRecordingOutboxDeadEvent(deadEvents),
                InstanceMocks.getStaleLockRelease(),
                InstanceMocks.getStatsProviderUnsatisfied(),
                transactions,
                InstanceMocks.of(null));
    }

    /** Seeds {@code count} PENDING events "{prefix}1".."{prefix}{count}" of aggregate {@code prefix}. */
    private static void seedChain(OutboxRepositoryMock target, String aggregate, int count) {
        Instant base = Instant.now().minusSeconds(60);
        for (int i = 1; i <= count; i++) {
            target.save(OutboxEvent.builder()
                    .id(aggregate + i)
                    .eventType("StockAdjusted")
                    .aggregateType("InventoryItem")
                    .aggregateId(aggregate)
                    .payload("{}")
                    .headers(Map.of())
                    .createdAt(base.plusMillis(i))
                    .status(OutboxEventStatus.PENDING)
                    .retryCount(0)
                    .build());
        }
    }

    /**
     * Chain-aware in-memory claim: up to {@code maxEventsPerAggregate} PENDING events per
     * aggregate, in store (= insertion = created_at) order.
     */
    private static class ChainRepository extends OutboxRepositoryMock {
        int claims;

        @Override
        public List<OutboxEvent> findPendingEvents(int batchSize) {
            return findPendingEvents(batchSize, 1);
        }

        /**
         * Like the real repositories, never hands out a PENDING event of an aggregate that has a
         * FAILED or DEAD event (the mock never persists PROCESSING) — without this, a drain loop
         * that keeps going after a partial failure would re-claim a released chain tail straight
         * away, which no real repository allows.
         */
        @Override
        public List<OutboxEvent> findPendingEvents(int batchSize, int maxEventsPerAggregate) {
            claims++;
            Set<String> blocked = new HashSet<>();
            for (OutboxEvent event : all()) {
                if (event.getStatus() == OutboxEventStatus.FAILED || event.getStatus() == OutboxEventStatus.DEAD) {
                    blocked.add(event.getAggregateId());
                }
            }

            Map<String, Integer> perAggregate = new HashMap<>();
            List<OutboxEvent> claimed = new ArrayList<>();
            for (OutboxEvent event : super.findPendingEvents(Integer.MAX_VALUE)) {
                if (claimed.size() == batchSize) break;
                if (blocked.contains(event.getAggregateId())) continue;
                if (perAggregate.merge(event.getAggregateId(), 1, Integer::sum) <= maxEventsPerAggregate) {
                    claimed.add(event);
                }
            }
            return claimed;
        }

        // FAILED events are retried by the FAILED claim in the real flow, but only after their
        // backoff; this mock has no clock, so never hand them out again within one test.
        @Override
        public List<OutboxEvent> findFailedEvents(int batchSize, int maxRetryCount) {
            return List.of();
        }
    }

    /** Records hand-off order; fails, or never completes, for chosen event ids. */
    private static class RecordingPublisher implements OutboxEventPublisher {
        final List<String> handedOff = new ArrayList<>();
        final Set<String> failing = new HashSet<>();
        final Set<String> hanging = new HashSet<>();

        @Override
        public void publish(OutboxEvent event) {
            throw new UnsupportedOperationException();
        }

        @Override
        public CompletableFuture<Void> publishAsync(OutboxEvent event) {
            handedOff.add(event.getId());
            if (hanging.contains(event.getId())) {
                return new CompletableFuture<>();
            }
            return failing.contains(event.getId())
                    ? CompletableFuture.failedFuture(new IllegalStateException("simulated failure " + event.getId()))
                    : CompletableFuture.completedFuture(null);
        }
    }

    // -------------------------------------------------------------------------
    // OutboxPayloadTransformer (encryption at rest)
    // -------------------------------------------------------------------------

    @Test
    void givenPayloadTransformer_whenPublishing_thenThePublisherGetsTheDecodedPayloadAndTheStoredOneStays() {
        List<String> publishedPayloads = new ArrayList<>();
        OutboxEventPublisher capturing = new OutboxEventPublisher() {
            @Override
            public void publish(OutboxEvent event) {
                throw new UnsupportedOperationException();
            }

            @Override
            public CompletableFuture<Void> publishAsync(OutboxEvent event) {
                publishedPayloads.add(event.getPayload());
                return CompletableFuture.completedFuture(null);
            }
        };
        OutboxEvent stored = OutboxRepositoryMock.pendingEvent("A").withPayload("}1:\"terces\"{");
        repository.save(stored);

        newProcessor(repository, capturing, new ReversingPayloadTransformer()).processOutbox();

        assertThat(publishedPayloads).containsExactly("{\"secret\":1}");
        assertThat(repository.get("A").getStatus()).isEqualTo(OutboxEventStatus.PUBLISHED);
        assertThat(repository.get("A").getPayload()).isEqualTo("}1:\"terces\"{");
    }

    /** A payload that can't be decoded (lost key, corrupted row) is a failed attempt, never a send. */
    @Test
    void givenDecodeFails_whenPublishing_thenTheEventIsFailedAndNothingIsSent() {
        OutboxEventPublisherMock sending = new OutboxEventPublisherMock();
        repository.save(OutboxRepositoryMock.pendingEvent("A"));
        var failingDecode = new io.github.damiangrudzien.cursus.core.spi.OutboxPayloadTransformer() {
            @Override public String encode(OutboxEvent event) { return event.getPayload(); }
            @Override public String decode(OutboxEvent storedEvent) { throw new IllegalStateException("no key"); }
        };

        newProcessor(repository, sending, failingDecode).processOutbox();

        assertThat(sending.getPublishAttempts()).isEmpty();
        assertThat(repository.get("A").getStatus()).isEqualTo(OutboxEventStatus.FAILED);
        assertThat(repository.get("A").getLastError()).contains("no key");
    }

    private OutboxProcessor newProcessor(OutboxRepositoryMock activeRepository, OutboxEventPublisher activePublisher,
                                         io.github.damiangrudzien.cursus.core.spi.OutboxPayloadTransformer transformer) {
        OutboxProcessingTransactions transactions = new OutboxProcessingTransactions(
                activeRepository, config, metrics, InstanceMocks.getLockRecoverable());
        return new OutboxProcessor(activePublisher,
                config,
                metrics,
                InstanceMocks.getRecordingOutboxDeadEvent(deadEvents),
                InstanceMocks.getStaleLockRelease(),
                InstanceMocks.getStatsProviderUnsatisfied(),
                transactions,
                InstanceMocks.of(transformer));
    }

    /** Throws on its first claim, then claims normally. */
    private static class ConflictingClaimRepository extends OutboxRepositoryMock {
        final boolean transientConflict;
        int claims;

        ConflictingClaimRepository(boolean transientConflict) {
            this.transientConflict = transientConflict;
        }

        @Override
        public List<OutboxEvent> findPendingEvents(int batchSize) {
            if (claims++ == 0) {
                throw new OutboxPersistenceException("Failed to claim outbox events",
                        new IllegalStateException("simulated deadlock"), transientConflict);
            }
            return super.findPendingEvents(batchSize);
        }
    }

    /** A claim that lost a race (a deadlock) skips the cycle; the next one claims normally. */
    @Test
    void givenAClaimThatLosesARace_whenProcessing_thenTheCycleIsSkippedAndTheNextOneClaims() {
        ConflictingClaimRepository conflicting = new ConflictingClaimRepository(true);
        conflicting.save(OutboxRepositoryMock.pendingEvent("A"));
        OutboxProcessor processor = newProcessor(conflicting);

        processor.processOutbox();
        assertThat(conflicting.get("A").getStatus()).isEqualTo(OutboxEventStatus.PENDING);

        processor.processOutbox();
        assertThat(conflicting.get("A").getStatus()).isEqualTo(OutboxEventStatus.PUBLISHED);
    }

    @Test
    void givenAClaimFailingForAnyOtherReason_whenProcessing_thenTheFailurePropagates() {
        ConflictingClaimRepository failing = new ConflictingClaimRepository(false);
        failing.save(OutboxRepositoryMock.pendingEvent("A"));
        OutboxProcessor processor = newProcessor(failing);

        assertThrows(OutboxPersistenceException.class, processor::processOutbox);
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
