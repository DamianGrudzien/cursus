package io.github.damiangrudzien.cursus.core.deployment;

import io.quarkus.builder.item.MultiBuildItem;

/**
 * Announces the {@code quarkus.cursus.publisher.type} value a publisher module implements, so that
 * core can validate the configured one without publisher modules knowing about each other.
 */
public final class OutboxPublisherBuildItem extends MultiBuildItem {

    private final String name;

    public OutboxPublisherBuildItem(String name) {
        this.name = name;
    }

    public String getName() {
        return name;
    }
}
