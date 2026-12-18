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
 * Build steps of {@code cursus-mongodb}.
 */
public class QuarkusMongodbBuildSteps {

    private static final String MONGODB = "mongodb";
    private static final DotName OUTBOX_SERVICE = DotName.createSimple(OutboxService.class);

    @BuildStep
    public FeatureBuildItem feature() {
        return new FeatureBuildItem("cursus-mongodb");
    }

    @BuildStep
    public OutboxStorageBuildItem announceStorageType() {
        return new OutboxStorageBuildItem(MONGODB);
    }

    /**
     * Only when MongoDB is selected: see {@code QuarkusJdbcBuildSteps.beans}.
     */
    @BuildStep
    public void beans(OutboxBuildTimeConfig buildTimeConfig, BuildProducer<AdditionalBeanBuildItem> beans) {
        if (MONGODB.equals(buildTimeConfig.repository().type())) {
            beans.produce(new AdditionalBeanBuildItem(MongoOutboxRepository.class, MongoOutboxService.class));
        }
    }

    /**
     * The repository looks its client up by name, so without this Quarkus wouldn't create a named
     * client's bean, and could remove an unused default one.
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
     * Fails the build when the application injects {@code OutboxService}, which relies on the
     * storage joining its JTA transaction and so can't work with MongoDB. A runtime lookup through
     * {@code Arc.container()} still gets the runtime error.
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
     * Checks the lease against the config sources visible at build time.
     */
    @BuildStep
    @Produce(ServiceStartBuildItem.class)
    public void validateMongodbConfig(OutboxBuildTimeConfig buildTimeConfig) {
        if (!MONGODB.equals(buildTimeConfig.repository().type())) {
            return; // another storage is selected: its own lease rule applies, not this one
        }
        Config config = ConfigProvider.getConfig();

        Duration leaseDuration = config.getOptionalValue("quarkus.cursus.mongodb.lease-duration", Duration.class)
                .orElse(Duration.parse(OutboxConfigRules.DEFAULT_LEASE_DURATION));
        Duration publishTimeout = config.getOptionalValue("quarkus.cursus.publish.timeout", Duration.class)
                .orElse(Duration.parse(OutboxConfigRules.DEFAULT_PUBLISH_TIMEOUT));

        OutboxConfigRules.checkLeaseLongerThanPublishTimeout("quarkus.cursus.mongodb.lease-duration",
                leaseDuration, publishTimeout);
    }
}
