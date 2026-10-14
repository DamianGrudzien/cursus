package io.github.damiangrudzien.outbox.mongodb.deployment;

import io.github.damiangrudzien.outbox.core.config.OutboxBuildTimeConfig;
import io.github.damiangrudzien.outbox.core.deployment.OutboxStorageBuildItem;
import io.github.damiangrudzien.outbox.core.service.OutboxService;
import io.github.damiangrudzien.outbox.mongodb.internal.MongoConfigRules;
import io.github.damiangrudzien.outbox.mongodb.internal.MongoOutboxRecorder;
import io.github.damiangrudzien.outbox.mongodb.MongoOutboxRepository;
import io.github.damiangrudzien.outbox.mongodb.MongoOutboxService;
import io.quarkus.arc.deployment.AdditionalBeanBuildItem;
import io.quarkus.arc.deployment.BeanContainerBuildItem;
import io.quarkus.arc.deployment.ValidationPhaseBuildItem;
import io.quarkus.arc.processor.InjectionPointInfo;
import io.quarkus.deployment.annotations.BuildProducer;
import io.quarkus.deployment.annotations.BuildStep;
import io.quarkus.deployment.annotations.ExecutionTime;
import io.quarkus.deployment.annotations.Produce;
import io.quarkus.deployment.annotations.Record;
import io.quarkus.deployment.builditem.FeatureBuildItem;
import io.quarkus.deployment.builditem.ServiceStartBuildItem;
import org.eclipse.microprofile.config.Config;
import org.eclipse.microprofile.config.ConfigProvider;
import org.jboss.jandex.DotName;

import java.time.Duration;

/**
 * Build-time steps for the {@code quarkus-outbox-mongodb} extension: registering the
 * {@link FeatureBuildItem}, announcing {@code "mongodb"} as a recognized {@code
 * quarkus.outbox.repository.type} value (see {@link OutboxStorageBuildItem}), exposing
 * {@code MongoOutboxRepository}/{@code MongoOutboxService} to ArC, guaranteeing collection
 * creation completes before {@code StartupEvent} fires, and validating MongoDB-specific
 * {@code OutboxConfig} at build time.
 */
public class QuarkusMongodbBuildSteps {

    private static final String MONGODB = "mongodb";
    private static final DotName OUTBOX_SERVICE = DotName.createSimple(OutboxService.class);

    /**
     * Registers this extension under the feature name {@code "dgq-mongodb-outbox"} — see
     * {@code QuarkusCoreBuildSteps.buildSteps()} for why every extension deployment module
     * needs to produce one of these.
     */
    @BuildStep
    public FeatureBuildItem buildSteps() {
        return new FeatureBuildItem("dgq-mongodb-outbox");
    }

    /**
     * Announces {@code "mongodb"} as a recognized {@code quarkus.outbox.repository.type} value — see
     * {@code QuarkusCoreBuildSteps.validateRepositoryType}.
     */
    @BuildStep
    public OutboxStorageBuildItem announceStorageType() {
        return new OutboxStorageBuildItem(MONGODB);
    }

    /**
     * Registers {@code MongoOutboxRepository} and {@code MongoOutboxService} as CDI beans via
     * {@link AdditionalBeanBuildItem} — this module ships without its own Jandex index, same
     * reason as {@code quarkus-outbox-jdbc}'s equivalent step.
     */
    @BuildStep
    public AdditionalBeanBuildItem additionalBuildStep() {
        return new AdditionalBeanBuildItem(MongoOutboxRepository.class, MongoOutboxService.class);
    }

    /**
     * Fails the build when the application uses {@code OutboxService} with MongoDB storage.
     * {@code OutboxService.publish()} relies on the storage joining the caller's JTA transaction,
     * which MongoDB doesn't: the event could not be saved atomically with the business write, so
     * {@code MongoOutboxRepository.save} throws at runtime. Rejecting the injection point here turns
     * that runtime failure on the first publish into a build error that names the fix. Covers
     * {@code @Inject OutboxService} and {@code Instance<OutboxService>}; a lookup through
     * {@code Arc.container()} at runtime still gets the runtime error.
     */
    @BuildStep
    public void rejectOutboxServiceWithMongodb(OutboxBuildTimeConfig buildTimeConfig,
                                               ValidationPhaseBuildItem validationPhase,
                                               BuildProducer<ValidationPhaseBuildItem.ValidationErrorBuildItem> errors) {
        if (!MONGODB.equals(buildTimeConfig.repository().type())) {
            return;
        }
        for (InjectionPointInfo injectionPoint : validationPhase.getContext().getInjectionPoints()) {
            if (OUTBOX_SERVICE.equals(injectionPoint.getRequiredType().name())) {
                errors.produce(new ValidationPhaseBuildItem.ValidationErrorBuildItem(new IllegalStateException(
                        "OutboxService can't be used with MongoDB storage (quarkus.outbox.repository.type=mongodb): "
                                + "MongoDB doesn't take part in JTA transactions, so OutboxService.publish() couldn't "
                                + "save the event atomically with your business write. Inject MongoOutboxService and "
                                + "call publish(event, session) inside your own ClientSession transaction instead. "
                                + "Injection point: " + injectionPoint.getTargetInfo())));
            }
        }
    }

    /**
     * Creates the outbox collection before {@code StartupEvent} fires — same mechanism as
     * {@code QuarkusJdbcBuildSteps.initOutboxTable}.
     */
    @BuildStep
    @Record(ExecutionTime.RUNTIME_INIT)
    public ServiceStartBuildItem initOutboxCollection(MongoOutboxRecorder recorder, BeanContainerBuildItem beanContainer) {
        recorder.validateConfig(beanContainer.getValue());
        recorder.createCollectionIfNeeded(beanContainer.getValue());
        return new ServiceStartBuildItem("outbox-mongodb-collection-init");
    }

    /**
     * MongoDB-specific {@code OutboxConfig} sanity check — mirrors {@code
     * QuarkusJdbcBuildSteps.validateJdbcConfig}'s lease-vs-publish-timeout rule. Read via plain
     * MicroProfile Config rather than injecting {@code OutboxConfig} directly, since it's a
     * runtime-phase mapping; this is a best-effort check against whatever config sources are
     * visible at build time.
     */
    @BuildStep
    @Produce(ServiceStartBuildItem.class)
    public void validateMongodbConfig() {
        Config config = ConfigProvider.getConfig();

        Duration leaseDuration = config.getOptionalValue("quarkus.outbox.mongodb.lease-duration", Duration.class)
                .orElse(Duration.ofSeconds(30));
        Duration publishTimeout = config.getOptionalValue("quarkus.outbox.publish.timeout", Duration.class)
                .orElse(Duration.ofSeconds(10));

        MongoConfigRules.checkLeaseLongerThanPublishTimeout(leaseDuration, publishTimeout);
    }
}
