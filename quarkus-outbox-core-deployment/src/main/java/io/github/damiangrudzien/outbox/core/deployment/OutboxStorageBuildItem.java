package io.github.damiangrudzien.outbox.core.deployment;

import io.quarkus.builder.item.MultiBuildItem;

/**
 * Produced once by each storage module's own deployment steps (e.g.
 * {@code QuarkusJdbcBuildSteps}, {@code QuarkusMongodbBuildSteps}) to announce the
 * {@code quarkus.outbox.repository.type} value it implements — {@code "jdbc"}, {@code "mongodb"}, etc.
 * <p>
 * {@code QuarkusCoreBuildSteps} consumes the collected {@code List<OutboxStorageBuildItem>} to
 * validate the configured {@code quarkus.outbox.repository.type} against whichever storage modules are
 * actually on the classpath, without storage modules needing to know about each other (they
 * deliberately don't depend on one another). Declaring a {@code List<OutboxStorageBuildItem>}
 * build-step parameter is enough for Quarkus to wait for every producer across the whole
 * augmentation classpath before the consuming step runs — no explicit {@code @Consume}/ordering
 * annotation needed for a {@code MultiBuildItem}.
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
