package io.github.damiangrudzien.cursus.stress.load;

/**
 * What the {@link LoadGenerator} should do. Every field is optional in the JSON request -
 * {@link #withDefaults()} fills in the gaps.
 *
 * @param ratePerSecond  target business transactions per second on this replica; 0 = as fast as
 *                       {@code threads} allow
 * @param durationSeconds how long to run
 * @param threads        concurrent worker threads (each one needs a DB connection)
 * @param inventoryShare fraction of transactions that adjust a hot inventory SKU instead of
 *                       driving the order lifecycle
 * @param hotSkus        number of distinct SKUs - fewer means hotter aggregates
 * @param rollbackRate   fraction of order creations that roll back after writing the outbox row
 * @param poisonRate     fraction of order creations whose event can never be published (DEAD)
 * @param payloadBytes   extra random (incompressible) bytes in every event's payload, to test
 *                       larger messages; 0 = the plain ~200-byte business payload
 */
public record LoadProfile(Integer ratePerSecond,
                          Integer durationSeconds,
                          Integer threads,
                          Double inventoryShare,
                          Integer hotSkus,
                          Double rollbackRate,
                          Double poisonRate,
                          Integer payloadBytes) {

    public LoadProfile withDefaults() {
        return new LoadProfile(
                ratePerSecond == null ? 200 : ratePerSecond,
                durationSeconds == null ? 60 : durationSeconds,
                threads == null ? 16 : threads,
                inventoryShare == null ? 0.2 : inventoryShare,
                hotSkus == null ? 500 : hotSkus,
                rollbackRate == null ? 0.02 : rollbackRate,
                poisonRate == null ? 0.0 : poisonRate,
                payloadBytes == null ? 0 : payloadBytes);
    }
}
