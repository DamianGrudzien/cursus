package io.github.damiangrudzien.cursus.stress.jdbc;

import io.github.damiangrudzien.cursus.stress.shop.Shop;
import io.quarkus.hibernate.orm.panache.PanacheEntityBase;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;

@Entity
@Table(name = "shop_order")
public class ShopOrder extends PanacheEntityBase {

    @Id
    public String id;

    @Column(name = "customer_id", nullable = false)
    public String customerId;

    @Column(name = "amount_cents", nullable = false)
    public long amountCents;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    public Shop.OrderStatus status;

    /**
     * Sequence number of the last event emitted for this order. Every mutation increments it
     * and emits exactly one outbox event carrying the new value, which the verifier uses to
     * check per-aggregate ordering and the report uses to check atomicity (see {@code ShopStore}).
     */
    @Column(name = "event_seq", nullable = false)
    public long eventSeq;

    @Column(name = "created_at", nullable = false)
    public Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    public Instant updatedAt;

    Shop.Order view() {
        return new Shop.Order(id, customerId, amountCents, status, eventSeq);
    }
}
