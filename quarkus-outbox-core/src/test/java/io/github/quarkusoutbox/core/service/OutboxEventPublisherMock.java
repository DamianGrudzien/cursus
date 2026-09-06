package io.github.quarkusoutbox.core.service;

import io.github.quarkusoutbox.core.model.OutboxEvent;
import io.github.quarkusoutbox.core.spi.OutboxEventPublisher;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

public class OutboxEventPublisherMock implements OutboxEventPublisher {


    @Override
    public void publish(OutboxEvent event) {

    }

    @Override
    public String publisherName() {
        return OutboxEventPublisher.super.publisherName();
    }

    @Override
    public CompletableFuture<Void> publishAsync(OutboxEvent event) {
        return CompletableFuture.supplyAsync(() -> null, CompletableFuture.delayedExecutor(200, TimeUnit.MILLISECONDS));
    }
}
