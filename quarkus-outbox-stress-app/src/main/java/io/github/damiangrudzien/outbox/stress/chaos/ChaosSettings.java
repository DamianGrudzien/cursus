package io.github.damiangrudzien.outbox.stress.chaos;

import jakarta.enterprise.context.ApplicationScoped;

/**
 * Runtime-adjustable fault injection for {@link ChaosPublisherDecorator}. Per replica - the
 * scenario scripts set it on every replica.
 *
 * @param failureRate  probability that a publish fails before anything is sent to Kafka
 * @param ackLossRate  probability that a publish is reported as failed after Kafka already
 *                     acknowledged it (lost ack) - forces a retry, i.e. a duplicate delivery
 * @param extraLatencyMs delay added before a publish outcome is reported; above
 *                     {@code outbox.publish.timeout-seconds} it turns into a timeout after the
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

    public Settings get() {
        return current;
    }

    public void set(Settings settings) {
        current = settings;
    }
}
