package io.github.damiangrudzien.cursus.stress.shop;

import java.util.Set;

/**
 * The stress apps' business domain, the same on every storage: {@code Order} aggregates move
 * through {@code CREATED -> PAID -> SHIPPED}, one transaction and one event per step;
 * {@code InventoryItem} aggregates (SKUs) receive {@code StockAdjusted} events and can be made
 * deliberately hot.
 */
public final class Shop {

    public static final String ORDER_TOPIC = "shop.orders";
    public static final String ORDER_AGGREGATE = "Order";
    public static final String INVENTORY_TOPIC = "shop.inventory";
    public static final String INVENTORY_AGGREGATE = "InventoryItem";

    public static final Set<String> TOPICS = Set.of(ORDER_TOPIC, INVENTORY_TOPIC);

    public enum OrderStatus { CREATED, PAID, SHIPPED }

    /** An order as the business API returns it. */
    public record Order(String id, String customerId, long amountCents, OrderStatus status, long eventSeq) {
    }

    /** A SKU as the business API returns it. */
    public record StockItem(String sku, long quantity, long eventSeq) {
    }

    private Shop() {
    }
}
