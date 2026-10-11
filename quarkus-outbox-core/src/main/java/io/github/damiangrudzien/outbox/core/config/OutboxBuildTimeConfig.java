package io.github.damiangrudzien.outbox.core.config;

import io.quarkus.runtime.annotations.ConfigPhase;
import io.quarkus.runtime.annotations.ConfigRoot;
import io.smallrye.config.ConfigMapping;
import io.smallrye.config.WithDefault;

/**
 * Build-time outbox configuration ({@code quarkus.outbox.*}) — fixed when the application is
 * built; changing a value requires a rebuild (or a dev-mode restart), and Quarkus warns if a
 * different value is supplied at runtime. Runtime settings are in {@link OutboxConfig}.
 */
@ConfigMapping(prefix = "quarkus.outbox")
@ConfigRoot(phase = ConfigPhase.BUILD_AND_RUN_TIME_FIXED)
public interface OutboxBuildTimeConfig {

    /**
     * Storage backend selection.
     */
    Repository repository();

    interface Repository {

        /**
         * Which built-in {@code OutboxRepository} implementation is activated: {@code jdbc},
         * {@code mongodb}, or whatever name a storage module on the classpath announces via
         * {@code OutboxStorageBuildItem}. The storage modules gate their beans with
         * {@code @IfBuildProperty(name = "quarkus.outbox.repository.type", ...)} (only the JDBC
         * module also activates when it is unset), and
         * {@code QuarkusCoreBuildSteps.validateRepositoryType} fails the build if no storage
         * module on the classpath provides the configured name.
         * Default: {@code jdbc}
         */
        @WithDefault("jdbc")
        String type();
    }
}
