package io.github.damiangrudzien.outbox.stress.verify;

/**
 * One Kafka record as seen by the verifier, reduced to what the checks need.
 */
record ReceivedEvent(String topic, int partition, long offset, String eventId, String aggregateType,
                     String aggregateId, long seq, long createdAtMs) {
}
