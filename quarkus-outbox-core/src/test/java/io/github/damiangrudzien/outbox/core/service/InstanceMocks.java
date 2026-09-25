package io.github.damiangrudzien.outbox.core.service;

import io.github.damiangrudzien.outbox.core.monitoring.OutboxDeadEvent;
import io.github.damiangrudzien.outbox.core.spi.OutboxStatsProvider;
import io.github.damiangrudzien.outbox.core.spi.StaleLockRecoverable;
import io.github.damiangrudzien.outbox.core.spi.StaleLockRelease;
import jakarta.enterprise.event.Event;
import jakarta.enterprise.event.NotificationOptions;
import jakarta.enterprise.inject.Instance;
import jakarta.enterprise.util.TypeLiteral;
import org.jetbrains.annotations.NotNull;

import java.lang.annotation.Annotation;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

public class InstanceMocks {

    public static Instance<StaleLockRecoverable> getLockRecoverable() {
        return new Instance<StaleLockRecoverable>() {
            @Override
            public Instance<StaleLockRecoverable> select(Annotation... qualifiers) {
                throw new UnsupportedOperationException();
            }

            @Override
            public <U extends StaleLockRecoverable> Instance<U> select(Class<U> subtype, Annotation... qualifiers) {
                throw new UnsupportedOperationException();
            }

            @Override
            public <U extends StaleLockRecoverable> Instance<U> select(TypeLiteral<U> subtype, Annotation... qualifiers) {
                throw new UnsupportedOperationException();
            }

            @Override
            public boolean isUnsatisfied() {
                return true;
            }

            @Override
            public boolean isAmbiguous() {
                throw new UnsupportedOperationException();
            }

            @Override
            public void destroy(StaleLockRecoverable instance) {
                throw new UnsupportedOperationException();
            }

            @Override
            public Handle<StaleLockRecoverable> getHandle() {
                throw new UnsupportedOperationException();
            }

            @Override
            public Iterable<? extends Handle<StaleLockRecoverable>> handles() {
                throw new UnsupportedOperationException();
            }

            @Override
            public StaleLockRecoverable get() {
                return null;
            }

            @Override
            public @org.jetbrains.annotations.NotNull Iterator<StaleLockRecoverable> iterator() {
                throw new UnsupportedOperationException();
            }
        };
    }

    public static Instance<StaleLockRelease> getStaleLockRelease() {
        return new Instance<StaleLockRelease>() {
            @Override
            public Instance<StaleLockRelease> select(Annotation... qualifiers) {
                throw new UnsupportedOperationException();
            }

            @Override
            public <U extends StaleLockRelease> Instance<U> select(Class<U> subtype, Annotation... qualifiers) {
                throw new UnsupportedOperationException();
            }

            @Override
            public <U extends StaleLockRelease> Instance<U> select(TypeLiteral<U> subtype, Annotation... qualifiers) {
                throw new UnsupportedOperationException();
            }

            @Override
            public boolean isUnsatisfied() {
                return true;
            }

            @Override
            public boolean isAmbiguous() {
                throw new UnsupportedOperationException();
            }

            @Override
            public void destroy(StaleLockRelease instance) {
                throw new UnsupportedOperationException();
            }

            @Override
            public Handle<StaleLockRelease> getHandle() {
                throw new UnsupportedOperationException();
            }

            @Override
            public Iterable<? extends Handle<StaleLockRelease>> handles() {
                throw new UnsupportedOperationException();
            }

            @Override
            public StaleLockRelease get() {
                return null;
            }

            @Override
            public @NotNull Iterator<StaleLockRelease> iterator() {
                throw new UnsupportedOperationException();
            }
        };
    }

    public static Instance<OutboxStatsProvider> getStatsProviderUnsatisfied() {
        return new Instance<OutboxStatsProvider>() {
            @Override
            public Instance<OutboxStatsProvider> select(Annotation... qualifiers) {
                throw new UnsupportedOperationException();
            }

            @Override
            public <U extends OutboxStatsProvider> Instance<U> select(Class<U> subtype, Annotation... qualifiers) {
                throw new UnsupportedOperationException();
            }

            @Override
            public <U extends OutboxStatsProvider> Instance<U> select(TypeLiteral<U> subtype, Annotation... qualifiers) {
                throw new UnsupportedOperationException();
            }

            @Override
            public boolean isUnsatisfied() {
                return true;
            }

            @Override
            public boolean isAmbiguous() {
                throw new UnsupportedOperationException();
            }

            @Override
            public void destroy(OutboxStatsProvider instance) {
                throw new UnsupportedOperationException();
            }

            @Override
            public Handle<OutboxStatsProvider> getHandle() {
                throw new UnsupportedOperationException();
            }

            @Override
            public Iterable<? extends Handle<OutboxStatsProvider>> handles() {
                throw new UnsupportedOperationException();
            }

            @Override
            public OutboxStatsProvider get() {
                return null;
            }

            @Override
            public @NotNull Iterator<OutboxStatsProvider> iterator() {
                throw new UnsupportedOperationException();
            }
        };
    }

    public static Event<OutboxDeadEvent> getOutboxDeadEvent() {
        return getRecordingOutboxDeadEvent(new ArrayList<>());
    }

    /**
     * Same as {@link #getOutboxDeadEvent()}, but every event passed to {@code fireAsync} is
     * appended to {@code sink} — lets tests assert how many times (and with what payload)
     * {@code OutboxProcessor} notified DEAD events, e.g. to catch a regression where a single
     * DEAD transition fires the CDI event more than once.
     */
    public static Event<OutboxDeadEvent> getRecordingOutboxDeadEvent(List<OutboxDeadEvent> sink) {
        return new Event<OutboxDeadEvent>() {
            @Override
            public void fire(OutboxDeadEvent event) {
                sink.add(event);
            }

            @Override
            public <U extends OutboxDeadEvent> CompletionStage<U> fireAsync(U event) {
                sink.add(event);
                return CompletableFuture.completedFuture(event);
            }

            @Override
            public <U extends OutboxDeadEvent> CompletionStage<U> fireAsync(U event, NotificationOptions options) {
                return null;
            }

            @Override
            public Event<OutboxDeadEvent> select(Annotation... qualifiers) {
                return null;
            }

            @Override
            public <U extends OutboxDeadEvent> Event<U> select(Class<U> subtype, Annotation... qualifiers) {
                return null;
            }

            @Override
            public <U extends OutboxDeadEvent> Event<U> select(TypeLiteral<U> subtype, Annotation... qualifiers) {
                return null;
            }
        };
    }

    /** An {@link Instance} that is satisfied with {@code value}, or unsatisfied if it is {@code null}. */
    public static <T> Instance<T> of(T value) {
        return new Instance<T>() {
            @Override
            public Instance<T> select(Annotation... qualifiers) {
                throw new UnsupportedOperationException();
            }

            @Override
            public <U extends T> Instance<U> select(Class<U> subtype, Annotation... qualifiers) {
                throw new UnsupportedOperationException();
            }

            @Override
            public <U extends T> Instance<U> select(TypeLiteral<U> subtype, Annotation... qualifiers) {
                throw new UnsupportedOperationException();
            }

            @Override
            public boolean isUnsatisfied() {
                return value == null;
            }

            @Override
            public boolean isAmbiguous() {
                return false;
            }

            @Override
            public void destroy(T instance) {
                throw new UnsupportedOperationException();
            }

            @Override
            public Handle<T> getHandle() {
                throw new UnsupportedOperationException();
            }

            @Override
            public Iterable<? extends Handle<T>> handles() {
                throw new UnsupportedOperationException();
            }

            @Override
            public T get() {
                return value;
            }

            @Override
            public @NotNull Iterator<T> iterator() {
                return value == null ? java.util.Collections.emptyIterator() : List.of(value).iterator();
            }
        };
    }
}
