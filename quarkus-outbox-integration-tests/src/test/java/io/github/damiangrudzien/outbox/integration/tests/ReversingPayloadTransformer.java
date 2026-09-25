package io.github.damiangrudzien.outbox.integration.tests;

import io.github.damiangrudzien.outbox.core.model.OutboxEvent;
import io.github.damiangrudzien.outbox.core.spi.OutboxPayloadTransformer;
import jakarta.enterprise.context.ApplicationScoped;

/**
 * Stand-in for an encryption-at-rest {@link OutboxPayloadTransformer}: the stored payload is the
 * reversed string, so {@link EndToEndOutboxKafkaIT} can check that the table holds the encoded
 * form while Kafka receives the original — i.e. that both hooks are wired through CDI in a real
 * application.
 */
@ApplicationScoped
public class ReversingPayloadTransformer implements OutboxPayloadTransformer {

    static String reverse(String value) {
        return new StringBuilder(value).reverse().toString();
    }

    @Override
    public String encode(OutboxEvent event) {
        return reverse(event.getPayload());
    }

    @Override
    public String decode(OutboxEvent storedEvent) {
        return reverse(storedEvent.getPayload());
    }
}
