package io.github.damiangrudzien.outbox.core.internal.config;

import io.github.damiangrudzien.outbox.core.config.OutboxConfig;
import io.quarkus.arc.runtime.BeanContainer;
import io.quarkus.runtime.annotations.Recorder;

/**
 * Re-checks {@link OutboxConfigRules} against the real runtime configuration at
 * {@code RUNTIME_INIT} — before {@code StartupEvent}, and therefore before the scheduler's first
 * tick (see {@code QuarkusCoreBuildSteps.validateRuntimeOutboxConfig}). The build-time check only
 * sees config sources visible during the build; values supplied at deployment (environment
 * variables, mounted config) bypass it, and a bad one should stop the application from starting
 * rather than surface as a failing scheduled job.
 */
@Recorder
public class OutboxConfigRecorder {

    /**
     * @param beanContainer the running ArC bean container, supplied by the
     *                      {@code @Record(RUNTIME_INIT)} build step at application startup
     */
    public void validate(BeanContainer beanContainer) {
        OutboxConfigRules.validate(beanContainer.beanInstance(OutboxConfig.class));
    }
}
