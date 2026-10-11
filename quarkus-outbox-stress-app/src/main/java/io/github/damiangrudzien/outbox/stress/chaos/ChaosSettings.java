package io.github.damiangrudzien.outbox.stress.chaos;

import jakarta.enterprise.context.ApplicationScoped;

import java.util.Collection;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Runtime-adjustable fault injection for {@link ChaosPublisherDecorator}. Per replica - the
 * scenario scripts set it on every replica.
 *
 * @param failureRate  probability that a publish fails before anything is sent to Kafka
 * @param ackLossRate  probability that a publish is reported as failed after Kafka already
 *                     acknowledged it (lost ack) - forces a retry, i.e. a duplicate delivery
 * @param extraLatencyMs delay added before a publish outcome is reported; above
 *                     {@code quarkus.outbox.publish.timeout} it turns into a timeout after the
 *                     record was really sent, another source of duplicates
 */
@ApplicationScoped
public class ChaosSettings {

    public record Settings(double failureRate, double ackLossRate, long extraLatencyMs) {

        public static final Settings NONE = new Settings(0, 0, 0);

        public Settings {
            if (failureRate < 0 || failureRate > 1 || ackLossRate < 0 || ackLossRate > 1 || extraLatencyMs < 0) {
                throw new IllegalArgumentException("rates must be within [0, 1] and latency >= 0");
            }
        }
    }

    private volatile Settings current = Settings.NONE;

    // Poison events an "operator" has fixed (see POST /stress/dead/requeue): let through from now on.
    private final Set<String> curedEventIds = ConcurrentHashMap.newKeySet();

    public Settings get() {
        return current;
    }

    public void set(Settings settings) {
        current = settings;
    }

    public void cure(Collection<String> eventIds) {
        curedEventIds.addAll(eventIds);
    }

    public boolean isCured(String eventId) {
        return curedEventIds.contains(eventId);
    }
}
