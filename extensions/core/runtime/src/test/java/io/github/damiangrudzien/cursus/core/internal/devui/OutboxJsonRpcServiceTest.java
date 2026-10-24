package io.github.damiangrudzien.cursus.core.internal.devui;

import io.github.damiangrudzien.cursus.core.model.OutboxEvent;
import io.github.damiangrudzien.cursus.core.model.OutboxEventStatus;
import io.github.damiangrudzien.cursus.core.spi.OutboxAdministration;
import io.github.damiangrudzien.cursus.core.spi.OutboxBacklogStats;
import io.github.damiangrudzien.cursus.core.spi.OutboxStatsProvider;
import jakarta.enterprise.inject.Instance;
import jakarta.enterprise.util.TypeLiteral;
import org.junit.jupiter.api.Test;

import java.lang.annotation.Annotation;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The Dev UI backend's behaviour that depends on which SPIs the storage module implements: the
 * backlog fallback without an {@link OutboxStatsProvider} (a custom repository — both built-in
 * ones have one), the error without {@link OutboxAdministration}, page-size capping and the live
 * labels. The JSON-RPC wiring itself is covered by the storage modules' {@code DevUiJsonRpcTest}s.
 */
class OutboxJsonRpcServiceTest {

    @Test
    void backlogUsesTheStatsProviderWhenThereIsOne() {
        OutboxJsonRpcService service = service(new FakeAdministration(), () -> new OutboxBacklogStats(1, 2, 3, 4, 5, 6));

        assertThat(service.getBacklog()).containsExactly(
                Map.entry("pending", 1L), Map.entry("failed", 2L), Map.entry("dead", 3L),
                Map.entry("oldestPendingAgeSeconds", 4L), Map.entry("blockedAggregates", 5L), Map.entry("blockedPending", 6L));
    }

    @Test
    void backlogFallsBackToCountsWithoutAStatsProvider() {
        FakeAdministration administration = new FakeAdministration();
        administration.counts = Map.of(OutboxEventStatus.PENDING, 7L, OutboxEventStatus.FAILED, 8L, OutboxEventStatus.DEAD, 9L);
        Map<String, Long> backlog = service(administration, null).getBacklog();

        assertThat(backlog).containsEntry("pending", 7L).containsEntry("failed", 8L).containsEntry("dead", 9L);
        assertThat(backlog.get("oldestPendingAgeSeconds")).isNull();
        assertThat(backlog.get("blockedAggregates")).isNull();
        assertThat(backlog.get("blockedPending")).isNull();
    }

    @Test
    void withoutAdministrationThePagesFailWithAnExplanation() {
        OutboxJsonRpcService service = service(null, null);

        assertThatThrownBy(service::getDeadCount)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("does not implement OutboxAdministration");
    }

    @Test
    void pageRequestsAreClampedBeforeReachingTheStorage() {
        FakeAdministration administration = new FakeAdministration();
        OutboxJsonRpcService service = service(administration, null);

        service.getDeadEvents(-5, 10_000);
        service.getFailedEvents(3, 0);

        assertThat(administration.pageRequests).containsExactly("DEAD 0 500", "FAILED 3 1");
    }

    @Test
    void liveLabelEmitsTheCurrentCountRightAway() {
        FakeAdministration administration = new FakeAdministration();
        administration.counts = Map.of(OutboxEventStatus.DEAD, 4L);

        String first = service(administration, null).streamDeadCount()
                .toUni().await().atMost(Duration.ofSeconds(5));

        assertThat(first).isEqualTo("4");
    }

    private static OutboxJsonRpcService service(OutboxAdministration administration, OutboxStatsProvider statsProvider) {
        OutboxJsonRpcService service = new OutboxJsonRpcService();
        service.administration = new SingleInstance<>(administration);
        service.statsProvider = new SingleInstance<>(statsProvider);
        return service;
    }

    private static final class FakeAdministration implements OutboxAdministration {
        Map<OutboxEventStatus, Long> counts = Map.of();
        final List<String> pageRequests = new ArrayList<>();

        @Override
        public long countByStatus(OutboxEventStatus status) {
            return counts.getOrDefault(status, 0L);
        }

        @Override
        public List<OutboxEvent> findByStatus(OutboxEventStatus status, int offset, int limit) {
            pageRequests.add(status + " " + offset + " " + limit);
            return List.of();
        }

        @Override
        public boolean requeueDeadEvent(String id) {
            return false;
        }
    }

    /** An {@link Instance} holding one bean, or none if {@code value} is null. */
    private record SingleInstance<T>(T value) implements Instance<T> {
        @Override public T get() { return value; }
        @Override public boolean isUnsatisfied() { return value == null; }
        @Override public boolean isAmbiguous() { return false; }
        @Override public Iterator<T> iterator() { return value == null ? List.<T>of().iterator() : List.of(value).iterator(); }
        @Override public Instance<T> select(Annotation... qualifiers) { throw new UnsupportedOperationException(); }
        @Override public <U extends T> Instance<U> select(Class<U> subtype, Annotation... qualifiers) { throw new UnsupportedOperationException(); }
        @Override public <U extends T> Instance<U> select(TypeLiteral<U> subtype, Annotation... qualifiers) { throw new UnsupportedOperationException(); }
        @Override public void destroy(T instance) { throw new UnsupportedOperationException(); }
        @Override public Handle<T> getHandle() { throw new UnsupportedOperationException(); }
        @Override public Iterable<? extends Handle<T>> handles() { throw new UnsupportedOperationException(); }
    }
}
