package io.github.damiangrudzien.cursus.mongodb.deployment;

import io.github.damiangrudzien.cursus.core.config.OutboxBuildTimeConfig;
import io.github.damiangrudzien.cursus.core.deployment.OutboxStorageBuildItem;
import io.github.damiangrudzien.cursus.core.internal.config.OutboxConfigRules;
import io.github.damiangrudzien.cursus.core.service.OutboxService;
import io.github.damiangrudzien.cursus.mongodb.MongoOutboxRepository;
import io.github.damiangrudzien.cursus.mongodb.MongoOutboxService;
import io.github.damiangrudzien.cursus.mongodb.OutboxMongodbBuildTimeConfig;
import io.github.damiangrudzien.cursus.mongodb.internal.MongoOutboxRecorder;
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
import io.quarkus.mongodb.deployment.spi.MongoClientBuildItem;
import org.eclipse.microprofile.config.Config;
import org.eclipse.microprofile.config.ConfigProvider;
import org.jboss.jandex.DotName;

import java.time.Duration;

/**
 * Build-time steps for the {@code cursus-mongodb} extension: registering the
 * {@link FeatureBuildItem}, announcing {@code "mongodb"} as a recognized {@code
 * quarkus.cursus.repository.type} value (see {@link OutboxStorageBuildItem}), exposing
 * {@code MongoOutboxRepository}/{@code MongoOutboxService} to ArC, guaranteeing collection
 * creation completes before {@code StartupEvent} fires, and validating MongoDB-specific
 * {@code OutboxConfig} at build time.
 */
public class QuarkusMongodbBuildSteps {

    private static final String MONGODB = "mongodb";
    private static final DotName OUTBOX_SERVICE = DotName.createSimple(OutboxService.class);

    /**
     * Registers this extension under the feature name {@code "cursus-mongodb"} — see
     * {@code QuarkusCoreBuildSteps.feature()} for why every extension deployment module
     * needs to produce one of these.
     */
    @BuildStep
    public FeatureBuildItem feature() {
        return new FeatureBuildItem("cursus-mongodb");
    }

    /**
     * Announces {@code "mongodb"} as a recognized {@code quarkus.cursus.repository.type} value — see
     * {@code QuarkusCoreBuildSteps.validateRepositoryType}.
     */
    @BuildStep
    public OutboxStorageBuildItem announceStorageType() {
        return new OutboxStorageBuildItem(MONGODB);
    }

    /**
     * Registers {@code MongoOutboxRepository} and {@code MongoOutboxService} as CDI beans via
     * {@link AdditionalBeanBuildItem} — this module ships without its own Jandex index — and
     * only with {@code quarkus.cursus.repository.type=mongodb}, for the reason given on
     * {@code cursus-jdbc}'s equivalent step.
     */
    @BuildStep
    public void beans(OutboxBuildTimeConfig buildTimeConfig, BuildProducer<AdditionalBeanBuildItem> beans) {
        if (MONGODB.equals(buildTimeConfig.repository().type())) {
            beans.produce(new AdditionalBeanBuildItem(MongoOutboxRepository.class, MongoOutboxService.class));
        }
    }

    /**
     * The client the outbox uses ({@code quarkus.cursus.mongodb.client}, the default one if unset).
     * {@code MongoOutboxRepository} looks it up by name instead of injecting it, so without this
     * Quarkus wouldn't create a named client's bean at all (it creates the ones injection points
     * ask for) and could remove an unused default one.
     */
    @BuildStep
    public void mongoClient(OutboxBuildTimeConfig buildTimeConfig, OutboxMongodbBuildTimeConfig mongodbBuildTimeConfig,
                            BuildProducer<MongoClientBuildItem> clients) {
        if (MONGODB.equals(buildTimeConfig.repository().type())) {
            clients.produce(mongodbBuildTimeConfig.client()
                    .map(MongoClientBuildItem::ofUnremovable)
                    .orElseGet(MongoClientBuildItem::defaultClientUnremovable));
        }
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
                        "OutboxService can't be used with MongoDB storage (quarkus.cursus.repository.type=mongodb): "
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
    public ServiceStartBuildItem initOutboxCollection(MongoOutboxRecorder recorder, BeanContainerBuildItem beanContainer,
                                                      OutboxBuildTimeConfig buildTimeConfig) {
        if (!MONGODB.equals(buildTimeConfig.repository().type())) {
            return null; // no MongoOutboxRepository bean, see beans()
        }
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
    public void validateMongodbConfig(OutboxBuildTimeConfig buildTimeConfig) {
        if (!MONGODB.equals(buildTimeConfig.repository().type())) {
            return; // another storage is selected: its own lease rule applies, not this one
        }
        Config config = ConfigProvider.getConfig();

        Duration leaseDuration = config.getOptionalValue("quarkus.cursus.mongodb.lease-duration", Duration.class)
                .orElse(Duration.ofSeconds(30));
        Duration publishTimeout = config.getOptionalValue("quarkus.cursus.publish.timeout", Duration.class)
                .orElse(Duration.ofSeconds(10));

        OutboxConfigRules.checkLeaseLongerThanPublishTimeout("quarkus.cursus.mongodb.lease-duration",
                leaseDuration, publishTimeout);
    }
}
