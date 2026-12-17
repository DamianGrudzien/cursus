package io.github.damiangrudzien.cursus.stress.jdbc;

import io.github.damiangrudzien.cursus.stress.shop.Shop;
import io.quarkus.hibernate.orm.panache.PanacheEntityBase;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

/**
 * A deliberately "hot" aggregate: the load generator funnels many events into a handful of
 * SKUs, which exercises both row-lock contention on the business side and the outbox's
 * per-aggregate claim limit (at most one chain of an aggregate per claim).
 */
@Entity
@Table(name = "inventory_item")
public class InventoryItem extends PanacheEntityBase {

    @Id
    public String sku;

    @Column(nullable = false)
    public long quantity;

    @Column(name = "event_seq", nullable = false)
    public long eventSeq;

    Shop.StockItem view() {
        return new Shop.StockItem(sku, quantity, eventSeq);
    }
}
