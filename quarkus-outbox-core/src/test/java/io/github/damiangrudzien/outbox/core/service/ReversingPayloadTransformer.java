package io.github.damiangrudzien.outbox.core.service;

import io.github.damiangrudzien.outbox.core.model.OutboxEvent;
import io.github.damiangrudzien.outbox.core.spi.OutboxPayloadTransformer;

/** Reverses the payload: trivially reversible, and obviously different from the input. */
public class ReversingPayloadTransformer implements OutboxPayloadTransformer {

    @Override
    public String encode(OutboxEvent event) {
        return new StringBuilder(event.getPayload()).reverse().toString();
    }

    @Override
    public String decode(OutboxEvent storedEvent) {
        return new StringBuilder(storedEvent.getPayload()).reverse().toString();
    }
}
