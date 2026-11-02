package io.github.damiangrudzien.cursus.core.internal.config;

import io.github.damiangrudzien.cursus.core.config.OutboxConfig;
import io.quarkus.arc.runtime.BeanContainer;
import io.quarkus.runtime.annotations.Recorder;

/**
 * Checks {@link OutboxConfigRules} against the real runtime configuration, before the scheduler's
 * first tick: values supplied at deployment never reach the build-time check.
 */
@Recorder
public class OutboxConfigRecorder {

    public void validate(BeanContainer beanContainer) {
        OutboxConfigRules.validate(beanContainer.beanInstance(OutboxConfig.class));
    }
}
