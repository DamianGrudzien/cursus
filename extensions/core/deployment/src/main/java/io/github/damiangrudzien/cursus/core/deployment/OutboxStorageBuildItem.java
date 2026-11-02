package io.github.damiangrudzien.cursus.core.deployment;

import io.quarkus.builder.item.MultiBuildItem;

/**
 * Announces the {@code quarkus.cursus.repository.type} value a storage module implements, so that
 * core can validate the configured one without storage modules knowing about each other.
 */
public final class OutboxStorageBuildItem extends MultiBuildItem {

    private final String name;

    public OutboxStorageBuildItem(String name) {
        this.name = name;
    }

    public String getName() {
        return name;
    }
}
