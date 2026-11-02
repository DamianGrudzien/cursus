package io.github.damiangrudzien.cursus.stress.verify;

/**
 * One broker record as seen by the verifier, reduced to what the checks need.
 */
record ReceivedEvent(String topic, int partition, long offset, String eventId, String aggregateType,
                     String aggregateId, long seq, long createdAtMs) {
}
