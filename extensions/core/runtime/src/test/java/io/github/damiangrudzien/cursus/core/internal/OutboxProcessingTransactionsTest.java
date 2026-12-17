package io.github.damiangrudzien.cursus.core.internal;

import io.github.damiangrudzien.cursus.core.config.OutboxConfig;
import io.github.damiangrudzien.cursus.core.model.OutboxEvent;
import io.github.damiangrudzien.cursus.core.model.OutboxEventStatus;
import io.github.damiangrudzien.cursus.core.service.InstanceMocks;
import io.github.damiangrudzien.cursus.core.service.OutboxRepositoryMock;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.smallrye.config.SmallRyeConfigBuilder;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;

class OutboxProcessingTransactionsTest {

    @Test
    void givenMoreFailedAndPendingEventsThanABatch_whenClaiming_thenEachKindGetsHalf() {
        ClaimingRepository repository = new ClaimingRepository(failed(20, 1), pending(20));

        OutboxProcessingTransactions.Claim claim = transactions(repository, Map.of()).claimBatch();

        assertThat(claim.toPublish()).hasSize(10);
        assertThat(claim.toPublish()).filteredOn(OutboxEvent::isFailed).hasSize(5);
        assertThat(claim.exhausted()).isEmpty();
    }

    @Test
    void givenFewPendingEvents_whenClaiming_thenFailedEventsTakeTheRestOfTheBatch() {
        ClaimingRepository repository = new ClaimingRepository(failed(20, 1), pending(2));

        OutboxProcessingTransactions.Claim claim = transactions(repository, Map.of()).claimBatch();

        assertThat(claim.toPublish()).hasSize(10);
        assertThat(claim.toPublish()).filteredOn(OutboxEvent::isFailed).hasSize(8);
    }

    @Test
    void givenFewFailedEvents_whenClaiming_thenPendingEventsTakeTheRestOfTheBatch() {
        ClaimingRepository repository = new ClaimingRepository(failed(2, 1), pending(20));

        OutboxProcessingTransactions.Claim claim = transactions(repository, Map.of()).claimBatch();

        assertThat(claim.toPublish()).hasSize(10);
        assertThat(claim.toPublish()).filteredOn(OutboxEvent::isPending).hasSize(8);
    }

    @Test
    void givenFailedEventsPastALoweredMaxAttempts_whenClaiming_thenTheyAreExhaustedNotPublished() {
        List<OutboxEvent> events = new ArrayList<>(failed(2, 5));
        events.addAll(failed(1, 1));
        ClaimingRepository repository = new ClaimingRepository(events, List.of());

        OutboxProcessingTransactions.Claim claim =
                transactions(repository, Map.of("quarkus.cursus.retry.max-attempts", "3")).claimBatch();

        assertThat(claim.exhausted()).extracting(OutboxEvent::getRetryCount).containsExactly(5, 5);
        assertThat(claim.toPublish()).extracting(OutboxEvent::getRetryCount).containsExactly(1);
    }

    @Test
    void givenRetriesDisabled_whenClaimingFailedEvents_thenTheyAreExhausted() {
        ClaimingRepository repository = new ClaimingRepository(failed(2, 1), pending(1));

        OutboxProcessingTransactions.Claim claim =
                transactions(repository, Map.of("quarkus.cursus.retry.enabled", "false")).claimBatch();

        assertThat(claim.exhausted()).hasSize(2);
        assertThat(claim.toPublish()).singleElement().matches(OutboxEvent::isPending);
    }

    private static OutboxProcessingTransactions transactions(ClaimingRepository repository,
                                                             Map<String, String> properties) {
        SmallRyeConfigBuilder builder = new SmallRyeConfigBuilder()
                .withMapping(OutboxConfig.class)
                .withDefaultValue("quarkus.cursus.polling.batch-size", "10")
                .withDefaultValue("quarkus.cursus.ordering.max-events-per-aggregate", "1");
        properties.forEach(builder::withDefaultValue);
        OutboxConfig config = builder.build().getConfigMapping(OutboxConfig.class);
        return new OutboxProcessingTransactions(repository, config,
                new OutboxMetrics(new SimpleMeterRegistry()), InstanceMocks.getLockRecoverable());
    }

    private static List<OutboxEvent> pending(int count) {
        return IntStream.range(0, count).mapToObj(i -> OutboxRepositoryMock.pendingEvent(UUID.randomUUID().toString()))
                .toList();
    }

    private static List<OutboxEvent> failed(int count, int retryCount) {
        return IntStream.range(0, count).mapToObj(i -> OutboxEvent.builder()
                        .id(UUID.randomUUID().toString())
                        .eventType("OrderCreated")
                        .aggregateType("Order")
                        .aggregateId(UUID.randomUUID().toString())
                        .payload("{}")
                        .createdAt(Instant.now())
                        .status(OutboxEventStatus.FAILED)
                        .retryCount(retryCount)
                        .build())
                .toList();
    }

    /** Hands each event out once, like a claim that leases what it returns. */
    private static final class ClaimingRepository extends OutboxRepositoryMock {
        private final Set<String> claimed = new HashSet<>();

        ClaimingRepository(List<OutboxEvent> failed, List<OutboxEvent> pending) {
            super(concat(failed, pending));
        }

        @Override
        public List<OutboxEvent> findPendingEvents(int batchSize) {
            return claim(all().stream().filter(OutboxEvent::isPending).toList(), batchSize);
        }

        @Override
        public List<OutboxEvent> findFailedEvents(int batchSize, int maxRetryCount) {
            return claim(all().stream()
                    .filter(event -> event.isFailed() && event.getRetryCount() < maxRetryCount).toList(), batchSize);
        }

        private List<OutboxEvent> claim(List<OutboxEvent> candidates, int batchSize) {
            List<OutboxEvent> result = candidates.stream()
                    .filter(event -> !claimed.contains(event.getId())).limit(batchSize).toList();
            result.forEach(event -> claimed.add(event.getId()));
            return result;
        }

        private static List<OutboxEvent> concat(List<OutboxEvent> a, List<OutboxEvent> b) {
            List<OutboxEvent> all = new ArrayList<>(a);
            all.addAll(b);
            return all;
        }
    }
}
