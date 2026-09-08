package io.github.damiangrudzien.outbox.core.service;

import io.github.damiangrudzien.outbox.core.model.OutboxEvent;
import io.github.damiangrudzien.outbox.core.spi.OutboxEventPublisher;
import io.github.damiangrudzien.outbox.core.spi.OutboxPublishException;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * {@link OutboxEventPublisher} test double with a configurable failure mode, so tests can
 * exercise {@code OutboxProcessor}'s success and failure handling without a real broker.
 */
public class OutboxEventPublisherMock implements OutboxEventPublisher {

    public enum Mode {
        /** publishAsync() returns an already-successful future. */
        SUCCESS,
        /** publishAsync() throws synchronously, like a producer failing before returning a future. */
        FAIL_SYNC,
        /** publishAsync() returns an already-failed future, like an async broker NACK. */
        FAIL_ASYNC
    }

    private volatile Mode mode = Mode.SUCCESS;
    private final List<OutboxEvent> publishAttempts = new CopyOnWriteArrayList<>();

    public void setMode(Mode mode) {
        this.mode = mode;
    }

    /** Every event this mock was asked to publish, successful or not, in call order. */
    public List<OutboxEvent> getPublishAttempts() {
        return publishAttempts;
    }

    @Override
    public void publish(OutboxEvent event) {
        publishAttempts.add(event);
        if (mode != Mode.SUCCESS) {
            throw new OutboxPublishException("mock publish failure for event: " + event.getId());
        }
    }

    @Override
    public String publisherName() {
        return OutboxEventPublisher.super.publisherName();
    }

    @Override
    public CompletableFuture<Void> publishAsync(OutboxEvent event) {
        publishAttempts.add(event);
        return switch (mode) {
            case SUCCESS -> CompletableFuture.completedFuture(null);
            case FAIL_SYNC -> throw new OutboxPublishException(
                    "mock synchronous publish failure for event: " + event.getId());
            case FAIL_ASYNC -> CompletableFuture.failedFuture(
                    new OutboxPublishException("mock async publish failure for event: " + event.getId()));
        };
    }
}
