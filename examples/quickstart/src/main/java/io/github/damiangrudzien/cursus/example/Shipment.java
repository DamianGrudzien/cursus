package io.github.damiangrudzien.cursus.example;

import io.quarkus.hibernate.orm.panache.PanacheEntity;
import jakarta.persistence.Entity;

/** What the consumer does with an order: ships it. */
@Entity
public class Shipment extends PanacheEntity {

    public Long orderId;

    public String customer;
}
