package io.github.damiangrudzien.cursus.example;

import java.math.BigDecimal;

/** The event's payload, as JSON. */
public record OrderCreated(Long orderId, String customer, BigDecimal total) {
}
