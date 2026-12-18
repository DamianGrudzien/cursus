package io.github.damiangrudzien.cursus.mongodb;

import com.mongodb.MongoException;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.Updates;
import io.github.damiangrudzien.cursus.core.config.OutboxConfig;
import io.github.damiangrudzien.cursus.core.model.OutboxEvent;
import io.github.damiangrudzien.cursus.core.model.OutboxEventStatus;
import io.github.damiangrudzien.cursus.core.spi.OutboxBacklogStats;
import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.junit.QuarkusTest;
import jakarta.inject.Inject;
import org.bson.Document;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

@QuarkusTest
@QuarkusTestResource(QuarkusTestResMongo.class)
class MongoOutboxRepositoryTestIT {

    @Inject
    MongoOutboxRepository repository;

    @Inject
    MongoOutboxService outboxService;

    @Inject
    MongoClient mongoClient;

    @Inject
    OutboxConfig config;

    @Inject
    OutboxMongodbConfig mongoConfig;

    @ConfigProperty(name = "quarkus.mongodb.database", defaultValue = "outbox")
    String databaseName;

    // What MongoOutboxRecorder does at startup; afterEach drops both collections.
    @BeforeEach
    void beforeEach() {
        repository.createCollectionIfNotExists();
    }

    @AfterEach
    void afterEach() {
        events().drop();
        mongoClient.getDatabase(databaseName).getCollection(mongoConfig.collectionName() + "_counters").drop();
    }

    private MongoCollection<Document> events() {
        return mongoClient.getDatabase(databaseName).getCollection(mongoConfig.collectionName());
    }

    private OutboxEvent pendingEvent(String aggregateId) {
        return OutboxEvent.builder()
                .eventType("OrderCreated")
                .aggregateType("Order")
                .aggregateId(aggregateId)
                .payload("{}")
                .build();
    }

    private void save(OutboxEvent event) {
        try (ClientSession session = mongoClient.startSession()) {
            repository.saveWithSession(event, session);
        }
    }

    /** Replicas of a first deployment start together: all of them may try to create the collections. */
    @Test
    void givenInstancesStartingTogether_whenAllCreateTheCollections_thenNoneFails() {
        afterEach(); // start without the collections
        List<CompletableFuture<Void>> starts = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            MongoOutboxRepository instance = new MongoOutboxRepository(mongoClient, config, mongoConfig, databaseName);
            starts.add(CompletableFuture.runAsync(instance::createCollectionIfNotExists));
        }

        Assertions.assertDoesNotThrow(() -> CompletableFuture.allOf(starts.toArray(CompletableFuture[]::new)).join());
    }

    @Test
    void givenSavedEvent_whenClaimed_thenReturnedAndMarkedProcessing() {
        OutboxEvent event = pendingEvent(UUID.randomUUID().toString());
        save(event);

        List<OutboxEvent> claimed = repository.findPendingEvents(10);

        Assertions.assertEquals(1, claimed.size());
        Assertions.assertEquals(event.getId(), claimed.get(0).getId());
        Assertions.assertEquals(OutboxEventStatus.PROCESSING, claimed.get(0).getStatus());

        // A second claim finds nothing more - the event is no longer PENDING.
        Assertions.assertTrue(repository.findPendingEvents(10).isEmpty());
    }

    @Test
    void givenTwoPendingEventsOfSameAggregate_whenClaiming_thenOnlyEarliestIsClaimable() {
        String aggregateId = UUID.randomUUID().toString();
        OutboxEvent first = pendingEvent(aggregateId);
        save(first);
        OutboxEvent second = pendingEvent(aggregateId);
        save(second);

        List<OutboxEvent> claimed = repository.findPendingEvents(10);
        Assertions.assertEquals(1, claimed.size());
        Assertions.assertEquals(first.getId(), claimed.get(0).getId());

        // The second event of the aggregate stays blocked while the first is PROCESSING.
        Assertions.assertTrue(repository.findPendingEvents(10).isEmpty());

        // Once the first is persisted away from PROCESSING, the second becomes claimable.
        claimed.get(0).markPublished();
        repository.update(claimed.get(0));

        List<OutboxEvent> claimedAgain = repository.findPendingEvents(10);
        Assertions.assertEquals(1, claimedAgain.size());
        Assertions.assertEquals(second.getId(), claimedAgain.get(0).getId());
    }

    /** Two instances claiming the same event at the same moment: exactly one of them gets it. */
    @Test
    void givenTwoInstances_whenBothClaimTheSameEventAtOnce_thenOnlyOneGetsIt() throws Exception {
        MongoOutboxRepository repoA = new MongoOutboxRepository(mongoClient, config, mongoConfig, databaseName);
        MongoOutboxRepository repoB = new MongoOutboxRepository(mongoClient, config, mongoConfig, databaseName);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            for (int round = 0; round < 20; round++) {
                save(pendingEvent(UUID.randomUUID().toString()));
                CyclicBarrier start = new CyclicBarrier(2);
                Future<List<OutboxEvent>> claimA = pool.submit(() -> {
                    start.await();
                    return repoA.findPendingEvents(10);
                });
                Future<List<OutboxEvent>> claimB = pool.submit(() -> {
                    start.await();
                    return repoB.findPendingEvents(10);
                });

                int totalClaimed = claimA.get(30, TimeUnit.SECONDS).size() + claimB.get(30, TimeUnit.SECONDS).size();
                Assertions.assertEquals(1, totalClaimed, "round " + round + ": exactly one claim may win");
            }
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void givenMultiplePendingEventsOfOneAggregate_whenClaimingWithChains_thenReturnsContiguousPrefix() {
        String aggregateId = UUID.randomUUID().toString();
        OutboxEvent e1 = pendingEvent(aggregateId);
        save(e1);
        OutboxEvent e2 = pendingEvent(aggregateId);
        save(e2);
        OutboxEvent e3 = pendingEvent(aggregateId);
        save(e3);

        List<OutboxEvent> claimed = repository.findPendingEvents(10, 2);

        Assertions.assertEquals(2, claimed.size());
        Assertions.assertEquals(List.of(e1.getId(), e2.getId()),
                claimed.stream().map(OutboxEvent::getId).toList());
        claimed.forEach(e -> Assertions.assertEquals(OutboxEventStatus.PROCESSING, e.getStatus()));

        // The third event is still blocked behind the first two, which are PROCESSING.
        Assertions.assertTrue(repository.findPendingEvents(10, 2).isEmpty());
    }

    @Test
    void givenFailedEventWithElapsedBackoff_whenClaimingFailed_thenReturnedAndMarkedProcessing() {
        OutboxEvent event = pendingEvent(UUID.randomUUID().toString());
        save(event);
        List<OutboxEvent> claimed = repository.findPendingEvents(10);
        OutboxEvent failing = claimed.get(0);
        failing.markFailed("boom", Duration.ZERO);
        repository.update(failing);

        List<OutboxEvent> retried = repository.findFailedEvents(10, 5);

        Assertions.assertEquals(1, retried.size());
        Assertions.assertEquals(failing.getId(), retried.get(0).getId());
        Assertions.assertEquals(OutboxEventStatus.PROCESSING, retried.get(0).getStatus());
    }

    @Test
    void givenStaleLease_whenRecoveringStaleLocks_thenEventIsResetToPending() {
        save(pendingEvent(UUID.randomUUID().toString()));
        repository.findPendingEvents(10); // claims it, sets a lease ~30s in the future

        // Directly expire the lease in the DB to simulate time passing / a crash.
        events().updateMany(Filters.eq("status", "PROCESSING"),
                Updates.set("lockedUntil", Date.from(Instant.now().minusSeconds(60))));

        long recovered = repository.recoverStaleLocks();

        Assertions.assertEquals(1, recovered);
        Assertions.assertEquals(1, repository.findPendingEvents(10).size());
    }

    @Test
    void givenInFlightLease_whenReleasingOnShutdown_thenEventIsResetToPendingImmediately() {
        MongoOutboxRepository repo = new MongoOutboxRepository(mongoClient, config, mongoConfig, databaseName);
        save(pendingEvent(UUID.randomUUID().toString()));
        repo.findPendingEvents(10); // leases not yet expired

        long released = repo.releaseStaleLocks();

        Assertions.assertEquals(1, released);
        Assertions.assertEquals(1, repository.findPendingEvents(10).size());
    }

    @Test
    void givenPublishedEventsOlderThanRetention_whenCleaningUp_thenBatchSizeIsRespected() {
        for (int i = 0; i < 5; i++) {
            OutboxEvent event = pendingEvent(UUID.randomUUID().toString());
            save(event);
            List<OutboxEvent> claimed = repository.findPendingEvents(1);
            OutboxEvent toPublish = claimed.get(0);
            toPublish.markPublished();
            repository.update(toPublish);
        }
        // Force publishedAt into the past so every row is eligible for cleanup.
        events().updateMany(Filters.eq("status", "PUBLISHED"),
                Updates.set("publishedAt", Date.from(Instant.now().minusSeconds(3600 * 24 * 30))));

        int firstBatch = repository.deletePublishedOlderThan(Duration.ofDays(7), 3);
        int secondBatch = repository.deletePublishedOlderThan(Duration.ofDays(7), 3);

        Assertions.assertEquals(3, firstBatch);
        Assertions.assertEquals(2, secondBatch);
    }

    @Test
    void givenSessionAbortedAfterPublish_thenEventIsNotPersisted() {
        OutboxEvent event = pendingEvent(UUID.randomUUID().toString());
        try (ClientSession session = mongoClient.startSession()) {
            session.startTransaction();
            outboxService.publish(event, session);
            session.abortTransaction();
        }

        Assertions.assertTrue(repository.findPendingEvents(10).isEmpty());
    }

    @Test
    void givenSessionCommittedAfterPublish_thenEventIsPersistedAndClaimable() {
        OutboxEvent event = pendingEvent(UUID.randomUUID().toString());
        try (ClientSession session = mongoClient.startSession()) {
            session.startTransaction();
            outboxService.publish(event, session);
            session.commitTransaction();
        }

        List<OutboxEvent> claimed = repository.findPendingEvents(10);
        Assertions.assertEquals(1, claimed.size());
        Assertions.assertEquals(event.getId(), claimed.get(0).getId());
    }

    // -------------------------------------------------------------------------
    // Concurrent publishing transactions (the per-aggregate seq counter)
    // -------------------------------------------------------------------------

    private OutboxEvent pendingEvent(String aggregateId, Instant createdAt) {
        return OutboxEvent.builder()
                .eventType("OrderCreated")
                .aggregateType("Order")
                .aggregateId(aggregateId)
                .payload("{}")
                .createdAt(createdAt)
                .build();
    }

    /** Transactions of different aggregates don't conflict: each has its own counter. */
    @Test
    void givenConcurrentTransactionsOfDifferentAggregates_whenBothPublish_thenBothCommit() {
        OutboxEvent a = pendingEvent(UUID.randomUUID().toString());
        OutboxEvent b = pendingEvent(UUID.randomUUID().toString());

        try (ClientSession s1 = mongoClient.startSession(); ClientSession s2 = mongoClient.startSession()) {
            s1.startTransaction();
            outboxService.publish(a, s1);
            s2.startTransaction();
            outboxService.publish(b, s2);
            s2.commitTransaction();
            s1.commitTransaction();
        }

        Assertions.assertEquals(2, repository.countByStatus(OutboxEventStatus.PENDING));
    }

    @Test
    void givenConcurrentTransactionOfTheSameAggregate_whenPublishing_thenTheConflictIsRethrownUnwrapped() {
        String aggregateId = UUID.randomUUID().toString();
        try (ClientSession s1 = mongoClient.startSession(); ClientSession s2 = mongoClient.startSession()) {
            s1.startTransaction();
            outboxService.publish(pendingEvent(aggregateId), s1);
            s2.startTransaction();

            MongoException conflict = Assertions.assertThrows(MongoException.class,
                    () -> outboxService.publish(pendingEvent(aggregateId), s2));

            Assertions.assertTrue(conflict.hasErrorLabel(MongoException.TRANSIENT_TRANSACTION_ERROR_LABEL),
                    "withTransaction retries only an exception carrying this label");
            s1.commitTransaction();
        }
    }

    /**
     * The second transaction of an aggregate is retried by withTransaction until the first one
     * committed, so seq follows commit order — here against createdAt, which is deliberately
     * earlier for the event committed second.
     */
    @Test
    void givenConcurrentTransactionsOfTheSameAggregate_whenUsingWithTransaction_thenTheyCommitInSeqOrder() throws Exception {
        String aggregateId = UUID.randomUUID().toString();
        OutboxEvent committedFirst = pendingEvent(aggregateId, Instant.now());
        OutboxEvent committedSecond = pendingEvent(aggregateId, Instant.now().minus(Duration.ofHours(1)));

        try (ClientSession s1 = mongoClient.startSession(); ClientSession s2 = mongoClient.startSession()) {
            s1.startTransaction();
            outboxService.publish(committedFirst, s1);

            CompletableFuture<Void> second = CompletableFuture.runAsync(() -> s2.withTransaction(() -> {
                outboxService.publish(committedSecond, s2);
                return null;
            }));
            Thread.sleep(300); // let the second transaction hit the conflict and retry a few times
            Assertions.assertFalse(second.isDone(), "the second transaction must wait for the first");
            s1.commitTransaction();
            second.get(30, TimeUnit.SECONDS);
        }

        List<OutboxEvent> claimed = repository.findPendingEvents(10, 5);
        Assertions.assertEquals(List.of(committedFirst.getId(), committedSecond.getId()),
                claimed.stream().map(OutboxEvent::getId).toList());
    }

    @Test
    void givenSessionWithoutTransaction_whenPublishing_thenRejected() {
        try (ClientSession session = mongoClient.startSession()) {
            Assertions.assertThrows(IllegalStateException.class,
                    () -> outboxService.publish(pendingEvent(UUID.randomUUID().toString()), session));
        }
        Assertions.assertEquals(0, repository.countByStatus(OutboxEventStatus.PENDING));
    }

    /** seq is per aggregate, so which aggregates a claim serves first goes by createdAt. */
    @Test
    void givenAggregatesSavedInReverseCreatedAtOrder_whenClaimingFewerThanAvailable_thenTheOldestIsServedFirst() {
        OutboxEvent newer = pendingEvent(UUID.randomUUID().toString(), Instant.now());
        save(newer);
        OutboxEvent older = pendingEvent(UUID.randomUUID().toString(), Instant.now().minus(Duration.ofMinutes(5)));
        save(older);

        List<OutboxEvent> claimed = repository.findPendingEvents(1, 5);

        Assertions.assertEquals(List.of(older.getId()), claimed.stream().map(OutboxEvent::getId).toList());
    }

    /** Heads first: one aggregate's long chain must not take the slots of other aggregates. */
    @Test
    void givenOneLongChainAndOtherAggregates_whenClaimingWithChains_thenEveryHeadIsServedBeforeTails() {
        Instant base = Instant.now().minus(Duration.ofMinutes(10));
        String hot = UUID.randomUUID().toString();
        List<OutboxEvent> hotEvents = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            OutboxEvent event = pendingEvent(hot, base.plusSeconds(i));
            hotEvents.add(event);
            save(event);
        }
        OutboxEvent cold1 = pendingEvent(UUID.randomUUID().toString(), base.plusSeconds(10));
        save(cold1);
        OutboxEvent cold2 = pendingEvent(UUID.randomUUID().toString(), base.plusSeconds(11));
        save(cold2);

        List<String> claimed = repository.findPendingEvents(4, 5).stream().map(OutboxEvent::getId).toList();

        Assertions.assertEquals(List.of(hotEvents.get(0).getId(), hotEvents.get(1).getId(), cold1.getId(), cold2.getId()),
                claimed);
    }

    /** Blocked aggregates too many for one document (100k ids of 200 characters) don't fail a claim. */
    @Test
    void givenMoreBlockedAggregatesThanOneDocumentCanHold_whenClaiming_thenTheOthersAreStillClaimed() {
        Instant old = Instant.now().minus(Duration.ofHours(1));
        String padding = "x".repeat(190);
        List<Document> blocking = new ArrayList<>();
        for (int i = 0; i < 100_000; i++) {
            String aggregateId = padding + String.format("%010d", i);
            blocking.add(new Document("_id", "f-" + i).append("aggregateId", aggregateId).append("status", "FAILED")
                    .append("retryCount", 1).append("seq", 1L).append("createdAt", Date.from(old))
                    .append("nextRetryAt", Date.from(Instant.now().plus(Duration.ofHours(1)))));
            if (i < 50) {
                blocking.add(new Document("_id", "p-" + i).append("aggregateId", aggregateId).append("status", "PENDING")
                        .append("retryCount", 0).append("seq", 2L).append("createdAt", Date.from(old.plusSeconds(1))));
            }
        }
        events().insertMany(blocking);
        OutboxEvent free = pendingEvent(UUID.randomUUID().toString(), Instant.now());
        save(free);

        Assertions.assertEquals(List.of(free.getId()), ids(repository.findPendingEvents(10, 5)));
    }

    /**
     * The claim walks the PENDING events in chunks, continuing after the last (createdAt, _id) it
     * read: a hot aggregate's events in front, all with the same createdAt, must be passed without
     * skipping or repeating one, and every aggregate behind them still served.
     */
    @Test
    void givenAHotAggregateSpanningManyWalkChunks_whenClaiming_thenTheAggregatesBehindItAreServed() {
        Instant sameInstant = Instant.now().minus(Duration.ofMinutes(5));
        String hot = UUID.randomUUID().toString();
        OutboxEvent hotHead = null;
        for (int i = 0; i < 300; i++) {
            OutboxEvent event = pendingEvent(hot, sameInstant);
            if (hotHead == null) hotHead = event;
            save(event);
        }
        List<String> cold = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            OutboxEvent event = pendingEvent(UUID.randomUUID().toString(), sameInstant.plusSeconds(1 + i));
            cold.add(event.getId());
            save(event);
        }

        List<String> claimed = ids(repository.findPendingEvents(4, 1));

        Assertions.assertEquals(4, claimed.size());
        Assertions.assertEquals(hotHead.getId(), claimed.get(0));
        Assertions.assertEquals(cold, claimed.subList(1, 4));
    }

    /**
     * Aggregates whose events share one createdAt, the first 200 of them blocked: the walk crosses
     * chunk boundaries inside that tie, and serves every free aggregate once, in _id order.
     */
    @Test
    void givenManyAggregatesWithTheSameCreatedAt_whenClaimingRepeatedly_thenEachFreeOneIsServedOnceInIdOrder() {
        Instant sameInstant = Instant.now().minus(Duration.ofMinutes(5));
        List<String> free = new ArrayList<>();
        for (int i = 0; i < 300; i++) {
            String aggregateId = "agg-" + i;
            if (i < 200) {
                insertRaw("f-" + i, aggregateId, OutboxEventStatus.FAILED, 1, sameInstant, Instant.now().plus(Duration.ofHours(1)));
            }
            insertRaw(String.format("e-%03d", i), aggregateId, OutboxEventStatus.PENDING, 2, sameInstant, null);
            if (i >= 200) {
                free.add(String.format("e-%03d", i));
            }
        }

        List<String> served = new ArrayList<>();
        List<OutboxEvent> claimed;
        while (!(claimed = repository.findPendingEvents(4, 1)).isEmpty()) {
            served.addAll(ids(claimed));
            for (OutboxEvent event : claimed) {
                event.markPublished();
                repository.update(event);
            }
        }

        Assertions.assertEquals(free, served);
    }

    // An event written straight to the collection, in a state publish() can't create.
    private void insertRaw(String id, String aggregateId, OutboxEventStatus status, long seq, Instant createdAt,
                           Instant nextRetryAt) {
        boolean leased = status == OutboxEventStatus.PROCESSING;
        events().insertOne(new Document("_id", id).append("eventType", "OrderCreated").append("aggregateType", "Order")
                .append("aggregateId", aggregateId).append("payload", "{}").append("headers", new Document())
                .append("status", status.name()).append("retryCount", status == OutboxEventStatus.PENDING ? 0 : 1)
                .append("lastError", null).append("createdAt", Date.from(createdAt)).append("publishedAt", null)
                .append("nextRetryAt", nextRetryAt == null ? null : Date.from(nextRetryAt)).append("seq", seq)
                .append("lockedBy", leased ? "another-instance" : null)
                .append("lockedUntil", leased ? Date.from(Instant.now().plus(Duration.ofMinutes(1))) : null));
    }

    private static Instant dueNow() {
        return Instant.now().minusSeconds(1);
    }

    // -------------------------------------------------------------------------
    // Retries, ordering.dead-blocks-aggregate, leases, cleanup
    // -------------------------------------------------------------------------

    /** A due retry waits while another event of its aggregate is in flight. */
    @Test
    void givenAFailedEventWhoseAggregateHasAnEventInFlight_whenClaimingFailed_thenItIsSkipped() {
        Instant base = Instant.now().minus(Duration.ofMinutes(1));
        insertRaw("held-failed", "held", OutboxEventStatus.FAILED, 2, base, dueNow());
        insertRaw("held-processing", "held", OutboxEventStatus.PROCESSING, 1, base, null);
        insertRaw("free-failed", "free", OutboxEventStatus.FAILED, 1, base.plusSeconds(1), dueNow());

        Assertions.assertEquals(List.of("free-failed"), ids(repository.findFailedEvents(10, 5)));
    }

    /** With dead-blocks-aggregate on, a DEAD event holds back both the PENDING and the FAILED events behind it. */
    @Test
    void givenDeadBlocksAggregate_whenClaiming_thenEventsBehindADeadOneWait() {
        Instant base = Instant.now().minus(Duration.ofMinutes(1));
        insertRaw("a-dead", "agg-a", OutboxEventStatus.DEAD, 1, base, null);
        insertRaw("a-pending", "agg-a", OutboxEventStatus.PENDING, 2, base.plusSeconds(1), null);
        insertRaw("b-dead", "agg-b", OutboxEventStatus.DEAD, 1, base, null);
        insertRaw("b-failed", "agg-b", OutboxEventStatus.FAILED, 2, base.plusSeconds(1), dueNow());

        Assertions.assertTrue(repository.findPendingEvents(10, 5).isEmpty());
        Assertions.assertTrue(repository.findFailedEvents(10, 5).isEmpty());
    }

    /** With dead-blocks-aggregate off, a DEAD event holds nothing back. */
    @Test
    void givenDeadAllowsAggregate_whenClaiming_thenEventsBehindADeadOneAreClaimed() {
        MongoOutboxRepository deadAllows = new MongoOutboxRepository(mongoClient, deadAllowsAggregate(), mongoConfig,
                databaseName);
        Instant base = Instant.now().minus(Duration.ofMinutes(1));
        insertRaw("a-dead", "agg-a", OutboxEventStatus.DEAD, 1, base, null);
        insertRaw("a-pending", "agg-a", OutboxEventStatus.PENDING, 2, base.plusSeconds(1), null);
        insertRaw("b-dead", "agg-b", OutboxEventStatus.DEAD, 1, base, null);
        insertRaw("b-failed", "agg-b", OutboxEventStatus.FAILED, 2, base.plusSeconds(1), dueNow());

        Assertions.assertEquals(List.of("a-pending"), ids(deadAllows.findPendingEvents(10, 5)));
        Assertions.assertEquals(List.of("b-failed"), ids(deadAllows.findFailedEvents(10, 5)));
        Assertions.assertEquals(0, deadAllows.currentBacklogStats().blockedAggregates());
    }

    // The test configuration with ordering.dead-blocks-aggregate=false.
    private OutboxConfig deadAllowsAggregate() {
        OutboxConfig.Ordering ordering = overriding(OutboxConfig.Ordering.class, config.ordering(),
                "deadBlocksAggregate", false);
        return overriding(OutboxConfig.class, config, "ordering", ordering);
    }

    @SuppressWarnings("unchecked")
    private static <T> T overriding(Class<T> type, T target, String method, Object value) {
        return (T) Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type},
                (proxy, invoked, args) -> invoked.getName().equals(method) ? value : invoked.invoke(target, args));
    }

    /** Shutdown releases only this instance's leases. */
    @Test
    void givenLeasesOfTwoInstances_whenOneReleasesOnShutdown_thenTheOtherKeepsItsLease() {
        MongoOutboxRepository repoA = new MongoOutboxRepository(mongoClient, config, mongoConfig, databaseName);
        MongoOutboxRepository repoB = new MongoOutboxRepository(mongoClient, config, mongoConfig, databaseName);
        save(pendingEvent(UUID.randomUUID().toString()));
        List<OutboxEvent> claimedByA = repoA.findPendingEvents(1);
        save(pendingEvent(UUID.randomUUID().toString()));
        List<OutboxEvent> claimedByB = repoB.findPendingEvents(1);

        Assertions.assertEquals(1, repoA.releaseStaleLocks());

        Assertions.assertEquals(ids(claimedByA), ids(repository.findByStatus(OutboxEventStatus.PENDING, 0, 10)));
        Assertions.assertEquals(ids(claimedByB), ids(repository.findByStatus(OutboxEventStatus.PROCESSING, 0, 10)));
    }

    /** DEAD cleanup goes by createdAt and deletes only events still DEAD. */
    @Test
    void givenDeadEventsOfDifferentAges_whenCleaningUpDead_thenOnlyTheOldOnesAreDeleted() {
        Instant old = Instant.now().minus(Duration.ofDays(30));
        insertRaw("dead-old-1", "agg-1", OutboxEventStatus.DEAD, 1, old, null);
        insertRaw("dead-old-2", "agg-2", OutboxEventStatus.DEAD, 1, old, null);
        insertRaw("pending-old", "agg-3", OutboxEventStatus.PENDING, 1, old, null);
        insertRaw("dead-new", "agg-4", OutboxEventStatus.DEAD, 1, Instant.now(), null);

        Assertions.assertEquals(2, repository.deleteDeadOlderThan(Duration.ofDays(7), 10));

        Assertions.assertEquals(List.of("dead-new"), ids(repository.findByStatus(OutboxEventStatus.DEAD, 0, 10)));
        Assertions.assertEquals(List.of("pending-old"), ids(repository.findByStatus(OutboxEventStatus.PENDING, 0, 10)));
    }

    // -------------------------------------------------------------------------
    // OutboxAdministration
    // -------------------------------------------------------------------------

    @Test
    void givenDeadEvents_whenBrowsingCountingAndRequeuing_thenTheyFollowTheOutboxAdministrationContract() {
        Instant base = Instant.parse("2026-01-01T00:00:00Z");
        for (int i = 3; i >= 1; i--) {
            // Saved newest first: the page order must come from createdAt, not from insertion.
            save(OutboxEvent.builder().id("D-" + i).eventType("E").aggregateType("A")
                    .aggregateId("agg-" + i).payload("{}").createdAt(base.plusSeconds(i)).build());
        }
        for (OutboxEvent claimed : repository.findPendingEvents(10)) {
            claimed.markFailed("boom", Duration.ZERO);
            claimed.markDead();
            repository.update(claimed);
        }

        Assertions.assertEquals(3, repository.countByStatus(OutboxEventStatus.DEAD));
        Assertions.assertEquals(List.of("D-1", "D-2"), ids(repository.findByStatus(OutboxEventStatus.DEAD, 0, 2)));
        Assertions.assertEquals(List.of("D-3"), ids(repository.findByStatus(OutboxEventStatus.DEAD, 2, 2)));
        Assertions.assertTrue(repository.findByStatus(OutboxEventStatus.DEAD, 3, 2).isEmpty());
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> repository.findByStatus(OutboxEventStatus.DEAD, 0, 0));

        Assertions.assertTrue(repository.requeueDeadEvent("D-1"));
        Assertions.assertFalse(repository.requeueDeadEvent("D-1"), "only a DEAD event can be requeued");
        Assertions.assertFalse(repository.requeueDeadEvent("no-such-event"));

        Assertions.assertEquals(2, repository.countByStatus(OutboxEventStatus.DEAD));
        List<OutboxEvent> pending = repository.findByStatus(OutboxEventStatus.PENDING, 0, 10);
        Assertions.assertEquals(List.of("D-1"), ids(pending));
        Assertions.assertEquals(0, pending.get(0).getRetryCount());
        Assertions.assertNull(pending.get(0).getLastError());
        Assertions.assertNull(pending.get(0).getNextRetryAt());
    }

    @Test
    void givenFailedDeadAndPendingEvents_whenComputingBacklogStats_thenCountsFollowTheOutboxBacklogStatsDefinition() {
        // A1 goes FAILED and B1 DEAD (dead-blocks-aggregate=true here); A2 and B2 then wait behind
        // them, C1 doesn't.
        OutboxEvent a1 = pendingEvent("agg-A");
        OutboxEvent b1 = pendingEvent("agg-B");
        save(a1);
        save(b1);
        for (OutboxEvent claimed : repository.findPendingEvents(10)) {
            claimed.markFailed("boom", Duration.ofHours(1));
            if (claimed.getId().equals(b1.getId())) {
                claimed.markDead();
            }
            repository.update(claimed);
        }
        save(pendingEvent("agg-A"));
        save(pendingEvent("agg-B"));
        save(OutboxEvent.builder().eventType("E").aggregateType("A").aggregateId("agg-C").payload("{}")
                .createdAt(Instant.now().minusSeconds(120)).build());

        OutboxBacklogStats stats = repository.currentBacklogStats();

        Assertions.assertEquals(3, stats.pendingCount());
        Assertions.assertEquals(1, stats.failedCount());
        Assertions.assertEquals(1, stats.deadCount());
        Assertions.assertEquals(2, stats.blockedAggregates());
        Assertions.assertEquals(2, stats.blockedPendingCount());
        Assertions.assertTrue(stats.oldestPendingAgeSeconds() >= 119, "oldest PENDING age: " + stats.oldestPendingAgeSeconds());
    }

    @Test
    void givenEmptyOutbox_whenComputingBacklogStats_thenEverythingIsZero() {
        Assertions.assertEquals(OutboxBacklogStats.EMPTY, repository.currentBacklogStats());
    }

    // -------------------------------------------------------------------------
    // Leases, pages, schema and counters
    // -------------------------------------------------------------------------

    /** A batch update writes the events still leased by this instance and leaves a reclaimed one alone. */
    @Test
    void givenOneEventReclaimedByAnotherInstance_whenUpdatingTheBatch_thenOnlyTheOthersAreWritten() {
        for (int i = 0; i < 3; i++) {
            save(pendingEvent(UUID.randomUUID().toString()));
        }
        List<OutboxEvent> claimed = repository.findPendingEvents(10);
        Assertions.assertEquals(3, claimed.size());
        String reclaimed = claimed.get(1).getId();
        events().updateOne(Filters.eq("_id", reclaimed), Updates.set("lockedBy", "another-instance"));

        claimed.forEach(OutboxEvent::markPublished);
        repository.updateAll(claimed);

        Assertions.assertEquals(List.of(reclaimed), ids(repository.findByStatus(OutboxEventStatus.PROCESSING, 0, 10)));
        Assertions.assertEquals(2, repository.countByStatus(OutboxEventStatus.PUBLISHED));
        Assertions.assertEquals("another-instance", events().find(Filters.eq("_id", reclaimed)).first().getString("lockedBy"));
    }

    /** FAILED events are paged by their next retry, soonest first, ties by id. */
    @Test
    void givenFailedEvents_whenBrowsingPages_thenTheyAreOrderedByNextRetry() {
        Instant base = Instant.parse("2026-01-01T00:00:00Z");
        insertRaw("failed-c", "agg-c", OutboxEventStatus.FAILED, 1, base, base.plusSeconds(30));
        insertRaw("failed-a", "agg-a", OutboxEventStatus.FAILED, 1, base.plusSeconds(3), base.plusSeconds(10));
        insertRaw("failed-d", "agg-d", OutboxEventStatus.FAILED, 1, base.plusSeconds(1), base.plusSeconds(30));
        insertRaw("failed-b", "agg-b", OutboxEventStatus.FAILED, 1, base.plusSeconds(2), base.plusSeconds(20));

        Assertions.assertEquals(List.of("failed-a", "failed-b"), ids(repository.findByStatus(OutboxEventStatus.FAILED, 0, 2)));
        Assertions.assertEquals(List.of("failed-c", "failed-d"), ids(repository.findByStatus(OutboxEventStatus.FAILED, 2, 2)));
        Assertions.assertTrue(repository.findByStatus(OutboxEventStatus.FAILED, 4, 2).isEmpty());
    }

    /** Auto-create makes the counters collection and exactly the indexes the README lists for creating them by hand. */
    @Test
    void givenAutoCreatedCollection_thenTheCountersCollectionAndTheDocumentedIndexesExist() {
        List<Document> keys = new ArrayList<>();
        events().listIndexes().forEach(index -> keys.add(index.get("key", Document.class)));

        Assertions.assertEquals(List.of(
                new Document("_id", 1),
                new Document("status", 1).append("createdAt", 1).append("_id", 1).append("aggregateId", 1),
                new Document("aggregateId", 1).append("status", 1).append("seq", 1),
                new Document("status", 1).append("nextRetryAt", 1),
                new Document("status", 1).append("publishedAt", 1)), keys);
        Assertions.assertTrue(mongoClient.getDatabase(databaseName).listCollectionNames().into(new ArrayList<>())
                .contains(mongoConfig.collectionName() + "_counters"));
    }

    /**
     * The first events of a new aggregate, published by two transactions: the one whose snapshot
     * predates the other's commit of the new counter conflicts and is retried, so seq is 1 and 2
     * in commit order.
     */
    @Test
    void givenTwoTransactionsPublishingANewAggregate_whenTheSecondSnapshotPredatesTheFirstCommit_thenItIsRetriedWithTheNextSeq() {
        String aggregateId = UUID.randomUUID().toString();
        OutboxEvent committedFirst = pendingEvent(aggregateId);
        OutboxEvent committedSecond = pendingEvent(aggregateId);
        List<Integer> attempts = new ArrayList<>();

        try (ClientSession s1 = mongoClient.startSession(); ClientSession s2 = mongoClient.startSession()) {
            s2.withTransaction(() -> {
                events().find(s2).first(); // takes the transaction's snapshot
                if (attempts.isEmpty()) {
                    s1.withTransaction(() -> {
                        outboxService.publish(committedFirst, s1);
                        return null;
                    });
                }
                attempts.add(attempts.size() + 1);
                outboxService.publish(committedSecond, s2);
                return null;
            });
        }

        Assertions.assertTrue(attempts.size() > 1, "the conflict must make withTransaction retry");
        Assertions.assertEquals(1L, events().find(Filters.eq("_id", committedFirst.getId())).first().getLong("seq"));
        Assertions.assertEquals(2L, events().find(Filters.eq("_id", committedSecond.getId())).first().getLong("seq"));
    }

    private static List<String> ids(List<OutboxEvent> events) {
        return events.stream().map(OutboxEvent::getId).toList();
    }
}
