package io.github.damiangrudzien.cursus.stress.verify;

import java.time.Duration;
import java.util.List;
import java.util.function.BooleanSupplier;

/**
 * Where {@link EventVerifier} reads what the outbox published, one implementation per broker,
 * chosen by {@code stress.broker} at build time ({@code kafka}, the default, or {@code rabbitmq}).
 * Used from the verifier's one thread, except {@link #wakeup()}.
 */
public interface VerifierSource {

    /**
     * Connects, creating whatever the broker needs so that every event the shop publishes is
     * received (topics, queues and bindings); retries until the broker answers or
     * {@code running} turns false.
     */
    void open(BooleanSupplier running);

    /** The next records, possibly none; waits up to {@code timeout} for the first. */
    List<ReceivedEvent> poll(Duration timeout);

    /** The records of the last poll are stored: never deliver them again. */
    void commit();

    /** Storing the records of the last poll failed: deliver them again. */
    void rewind();

    /** Makes a blocked {@link #poll} return, from another thread. */
    void wakeup();

    void close();

    /** Waits between retries; an interrupt ends the wait and stays set. */
    static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
