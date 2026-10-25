package io.github.damiangrudzien.cursus.example;

import io.quarkus.hibernate.orm.panache.PanacheEntity;
import jakarta.persistence.Entity;

import java.math.BigDecimal;

/** The business data: an order, persisted with Panache. */
@Entity
public class ShopOrder extends PanacheEntity {

    public String customer;

    public BigDecimal total;
}
