package io.github.quarkusoutbox.core.service;

import io.github.quarkusoutbox.core.monitoring.OutboxDeadEvent;
import io.github.quarkusoutbox.core.spi.StaleLockRecoverable;
import io.github.quarkusoutbox.core.spi.StaleLockRelease;
import jakarta.enterprise.event.Event;
import jakarta.enterprise.event.NotificationOptions;
import jakarta.enterprise.inject.Instance;
import jakarta.enterprise.util.TypeLiteral;
import org.jetbrains.annotations.NotNull;

import java.lang.annotation.Annotation;
import java.util.Iterator;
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

    public static Event<OutboxDeadEvent> getOutboxDeadEvent() {
        return new Event<OutboxDeadEvent>() {
            @Override
            public void fire(OutboxDeadEvent event) {

            }

            @Override
            public <U extends OutboxDeadEvent> CompletionStage<U> fireAsync(U event) {
                return null;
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
}
