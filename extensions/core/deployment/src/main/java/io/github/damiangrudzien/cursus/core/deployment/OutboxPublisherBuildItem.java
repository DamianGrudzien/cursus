package io.github.damiangrudzien.cursus.core.deployment;

import io.quarkus.builder.item.MultiBuildItem;

/**
 * Produced once by each publisher module's own deployment steps (e.g.
 * {@code QuarkusKafkaBuildSteps}, {@code QuarkusRabbitmqBuildSteps}) to announce the
 * {@code quarkus.cursus.publisher.type} value it implements - {@code "kafka"}, {@code "rabbitmq"},
 * etc. The publisher counterpart of {@link OutboxStorageBuildItem}:
 * {@code QuarkusCoreBuildSteps.validatePublisherType} checks the configured value against the
 * collected names, without publisher modules needing to know about each other.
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
