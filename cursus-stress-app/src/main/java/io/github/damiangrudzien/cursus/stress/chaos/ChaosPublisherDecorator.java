package io.github.damiangrudzien.cursus.stress.chaos;

import io.github.damiangrudzien.cursus.core.model.OutboxEvent;
import io.github.damiangrudzien.cursus.core.spi.OutboxEventPublisher;
import io.github.damiangrudzien.cursus.core.spi.OutboxPublishException;
import io.github.damiangrudzien.cursus.stress.shop.DomainEventPublisher;
import jakarta.annotation.Priority;
import jakarta.decorator.Decorator;
import jakarta.decorator.Delegate;
import jakarta.enterprise.inject.Any;
import jakarta.inject.Inject;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

/**
 * Wraps whatever {@link OutboxEventPublisher} is active (the library's Kafka publisher) with
 * fault injection driven by {@link ChaosSettings}. A CDI decorator rather than an
 * {@code @Alternative}, so the real publisher still does the actual sending.
 */
@Decorator
@Priority(10)
public abstract class ChaosPublisherDecorator implements OutboxEventPublisher {

    @Inject
    @Delegate
    @Any
    OutboxEventPublisher delegate;

    @Inject
    ChaosSettings chaos;

    @Override
    public CompletableFuture<Void> publishAsync(OutboxEvent event) {
        ChaosSettings.Settings settings = chaos.get();
        ThreadLocalRandom random = ThreadLocalRandom.current();

        if ("true".equals(event.getHeaders().get(DomainEventPublisher.HEADER_POISON)) && !chaos.isCured(event.getId())) {
            return CompletableFuture.failedFuture(new OutboxPublishException("chaos: poison event " + event.getId()));
        }
        if (random.nextDouble() < settings.failureRate()) {
            return CompletableFuture.failedFuture(new OutboxPublishException("chaos: injected broker failure"));
        }

        CompletableFuture<Void> sent = delegate.publishAsync(event);

        if (settings.extraLatencyMs() > 0) {
            sent = sent.thenCompose(ignored -> CompletableFuture.runAsync(() -> { },
                    CompletableFuture.delayedExecutor(settings.extraLatencyMs(), TimeUnit.MILLISECONDS)));
        }
        if (random.nextDouble() < settings.ackLossRate()) {
            sent = sent.thenCompose(ignored -> CompletableFuture.failedFuture(
                    new OutboxPublishException("chaos: ack lost after a successful send")));
        }
        return sent;
    }
}
