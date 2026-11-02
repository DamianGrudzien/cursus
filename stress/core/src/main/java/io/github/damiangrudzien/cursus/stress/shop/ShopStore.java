package io.github.damiangrudzien.cursus.stress.shop;

/**
 * The business side of a stress app, implemented once per storage. Every method is one business
 * transaction that changes one aggregate, increments its {@code eventSeq} and publishes exactly
 * one outbox event carrying that value (built by {@link StressEvents}) through the storage's own
 * publish path, in the same transaction. Writes of one aggregate must be serialized (a row lock,
 * or a conflicting document write), so that its events are inserted in {@code eventSeq} order.
 * <p>
 * Report invariants that rest on this contract: the sum of {@code eventSeq} over an aggregate type
 * equals its number of outbox events (atomicity), and per aggregate the events arrive on the broker in
 * {@code eventSeq} order (ordering).
 */
public interface ShopStore {

    /**
     * @param rollback throw {@link IntentionalRollbackException} after both writes, so the
     *                 transaction rolls back
     * @param poison   mark the {@code OrderCreated} event so the chaos decorator never lets it through
     */
    Shop.Order createOrder(String customerId, long amountCents, boolean rollback, boolean poison);

    /**
     * {@code CREATED -> PAID}.
     *
     * @throws jakarta.ws.rs.NotFoundException for an unknown order
     * @throws jakarta.ws.rs.WebApplicationException with status 409 for an order in another status
     */
    Shop.Order payOrder(String orderId);

    /** {@code PAID -> SHIPPED}; the same exceptions as {@link #payOrder}. */
    Shop.Order shipOrder(String orderId);

    /** Creates the SKU on its first adjustment. */
    Shop.StockItem adjustStock(String sku, long delta);
}
