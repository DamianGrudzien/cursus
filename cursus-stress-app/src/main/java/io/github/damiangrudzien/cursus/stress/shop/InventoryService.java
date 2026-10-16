package io.github.damiangrudzien.cursus.stress.shop;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.persistence.EntityManager;
import jakarta.persistence.LockModeType;
import jakarta.transaction.Transactional;

import java.util.Map;

@ApplicationScoped
public class InventoryService {

    public static final String TOPIC = "shop.inventory";
    public static final String AGGREGATE_TYPE = "InventoryItem";

    @Inject
    DomainEventPublisher events;

    @Inject
    EntityManager entityManager;

    @Transactional
    public InventoryItem adjust(String sku, long delta) {
        ensureExists(sku);
        InventoryItem item = InventoryItem.findById(sku, LockModeType.PESSIMISTIC_WRITE);
        item.quantity += delta;
        item.eventSeq++;

        events.publish(TOPIC, AGGREGATE_TYPE, sku, "StockAdjusted", item.eventSeq, false,
                Map.of("delta", delta, "quantity", item.quantity));
        return item;
    }

    // Concurrent first adjustments of the same SKU must not race on the INSERT.
    private void ensureExists(String sku) {
        entityManager.createNativeQuery(
                        "INSERT INTO inventory_item (sku, quantity, event_seq) VALUES (?1, 0, 0) ON CONFLICT (sku) DO NOTHING")
                .setParameter(1, sku)
                .executeUpdate();
    }
}
