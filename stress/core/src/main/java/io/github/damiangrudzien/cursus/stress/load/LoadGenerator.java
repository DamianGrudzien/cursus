package io.github.damiangrudzien.cursus.stress.load;

import io.github.damiangrudzien.cursus.stress.shop.IntentionalRollbackException;
import io.github.damiangrudzien.cursus.stress.shop.ShopStore;
import io.github.damiangrudzien.cursus.stress.shop.StressEvents;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.quarkus.runtime.ShutdownEvent;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.inject.Inject;
import org.jboss.logging.Logger;

import java.time.Instant;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;

/**
 * In-process traffic generator: worker threads call the real transactional business services
 * (exactly what a REST request would do, minus HTTP), rate limited to the requested throughput.
 * Orders go through CREATED -> PAID -> SHIPPED, so every order aggregate emits a sequence of
 * events whose order the verifier checks; a share of the traffic hammers a few hot SKUs.
 */
@ApplicationScoped
public class LoadGenerator {

    private static final Logger log = Logger.getLogger(LoadGenerator.class);
    private static final long SHUTDOWN_GRACE_SECONDS = 10;

    public record Status(boolean running, LoadProfile profile, Instant startedAt, Instant finishedAt,
                         long committed, long intentionalRollbacks, long errors,
                         Map<String, Long> committedByOperation, String lastError) {
    }

    @Inject
    ShopStore shop;

    @Inject
    StressEvents events;

    @Inject
    MeterRegistry registry;

    private volatile Run current;

    public synchronized Status start(LoadProfile requested) {
        if (current != null && current.isRunning()) {
            throw new IllegalStateException("A load run is already in progress");
        }
        LoadProfile profile = requested.withDefaults();
        events.setPaddingBytes(profile.payloadBytes());
        Run run = new Run(profile);
        ExecutorService workers = Executors.newFixedThreadPool(profile.threads(), r -> {
            Thread thread = new Thread(r, "stress-load");
            thread.setDaemon(true);
            return thread;
        });
        for (int i = 0; i < profile.threads(); i++) {
            workers.submit(() -> run.work());
        }
        workers.shutdown();
        run.workers = workers;
        current = run;
        Thread watcher = new Thread(() -> awaitFinish(run, workers), "stress-load-watch");
        watcher.setDaemon(true);
        watcher.start();
        log.infof("Load run started: %s", profile);
        return run.status();
    }

    public synchronized Status stop() {
        if (current != null) {
            current.stopRequested = true;
        }
        return status();
    }

    public Status status() {
        Run run = current;
        return run == null ? new Status(false, null, null, null, 0, 0, 0, Map.of(), null) : run.status();
    }

    /**
     * Stops the run and waits for the workers' in-flight business transactions. ShutdownEvent
     * observers run before the storage's extensions shut down; with Hibernate ORM, a transaction
     * still committing after that loses its pending entity writes (Hibernate skips the flush of a
     * session whose factory is closed) while the SQL already executed on its connection - the
     * outbox row - commits.
     */
    void onShutdown(@Observes ShutdownEvent event) {
        stop();
        Run run = current;
        if (run != null && run.workers != null) {
            try {
                if (!run.workers.awaitTermination(SHUTDOWN_GRACE_SECONDS, TimeUnit.SECONDS)) {
                    log.warnf("Load workers still running after %ss of shutdown", SHUTDOWN_GRACE_SECONDS);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private void awaitFinish(Run run, ExecutorService pool) {
        try {
            pool.awaitTermination(run.profile.durationSeconds() + 3600L, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        run.finishedAt = Instant.now();
        log.infof("Load run finished: %s", run.status());
    }

    private final class Run {

        final LoadProfile profile;
        final Instant startedAt = Instant.now();
        final long deadlineNanos;
        final long intervalNanos;
        final AtomicLong nextSlotNanos = new AtomicLong(System.nanoTime());
        final Queue<String> created = new ConcurrentLinkedQueue<>();
        final Queue<String> paid = new ConcurrentLinkedQueue<>();
        final AtomicLong creates = new AtomicLong();
        final AtomicLong payments = new AtomicLong();
        final AtomicLong shipments = new AtomicLong();
        final AtomicLong adjustments = new AtomicLong();
        final AtomicLong rollbacks = new AtomicLong();
        final AtomicLong errors = new AtomicLong();
        final Timer txTimer;
        volatile boolean stopRequested;
        volatile ExecutorService workers;
        volatile Instant finishedAt;
        volatile String lastError;

        Run(LoadProfile profile) {
            this.profile = profile;
            this.deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(profile.durationSeconds());
            this.intervalNanos = profile.ratePerSecond() > 0 ? 1_000_000_000L / profile.ratePerSecond() : 0;
            this.txTimer = Timer.builder("stress.business.tx")
                    .description("Business transaction (business write + outbox write) duration")
                    .publishPercentileHistogram()
                    .register(registry);
        }

        boolean isRunning() {
            return finishedAt == null;
        }

        void work() {
            while (!stopRequested && System.nanoTime() < deadlineNanos) {
                awaitSlot();
                long start = System.nanoTime();
                try {
                    executeOne();
                } catch (IntentionalRollbackException e) {
                    rollbacks.incrementAndGet();
                } catch (RuntimeException e) {
                    errors.incrementAndGet();
                    lastError = e.getClass().getSimpleName() + ": " + e.getMessage();
                    log.debug("Load operation failed", e);
                } finally {
                    txTimer.record(System.nanoTime() - start, TimeUnit.NANOSECONDS);
                }
            }
        }

        /**
         * Simple shared-schedule rate limiter; if workers fall behind (e.g. DB saturation) it
         * forgets the backlog rather than bursting to catch up.
         */
        private void awaitSlot() {
            if (intervalNanos == 0) {
                return;
            }
            long now = System.nanoTime();
            long slot = nextSlotNanos.getAndAdd(intervalNanos);
            if (slot < now - TimeUnit.SECONDS.toNanos(1)) {
                nextSlotNanos.set(now + intervalNanos);
                slot = now;
            }
            long wait = slot - now;
            if (wait > 0) {
                LockSupport.parkNanos(wait);
            }
        }

        private void executeOne() {
            ThreadLocalRandom random = ThreadLocalRandom.current();
            if (random.nextDouble() < profile.inventoryShare()) {
                shop.adjustStock("SKU-" + random.nextInt(profile.hotSkus()), random.nextLong(-5, 6));
                adjustments.incrementAndGet();
                return;
            }

            double lifecycle = random.nextDouble();
            if (lifecycle < 0.2) {
                String orderId = paid.poll();
                if (orderId != null) {
                    shop.shipOrder(orderId);
                    shipments.incrementAndGet();
                    return;
                }
            } else if (lifecycle < 0.5) {
                String orderId = created.poll();
                if (orderId != null) {
                    shop.payOrder(orderId);
                    paid.add(orderId);
                    payments.incrementAndGet();
                    return;
                }
            }

            boolean poison = random.nextDouble() < profile.poisonRate();
            boolean rollback = random.nextDouble() < profile.rollbackRate();
            String orderId = shop.createOrder("customer-" + random.nextInt(10_000),
                    random.nextLong(100, 100_000), rollback, poison).id();
            created.add(orderId);
            creates.incrementAndGet();
        }

        Status status() {
            long committed = creates.get() + payments.get() + shipments.get() + adjustments.get();
            return new Status(isRunning(), profile, startedAt, finishedAt, committed, rollbacks.get(), errors.get(),
                    Map.of("OrderCreated", creates.get(), "OrderPaid", payments.get(),
                            "OrderShipped", shipments.get(), "StockAdjusted", adjustments.get()),
                    lastError);
        }
    }
}
