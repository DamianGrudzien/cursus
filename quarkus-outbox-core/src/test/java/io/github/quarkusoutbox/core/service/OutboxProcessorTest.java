package io.github.quarkusoutbox.core.service;

import io.github.quarkusoutbox.core.config.OutboxConfig;
import io.github.quarkusoutbox.core.monitoring.OutboxMetrics;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.smallrye.config.SmallRyeConfig;
import io.smallrye.config.SmallRyeConfigBuilder;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;

public class OutboxProcessorTest {

    private MeterRegistry registry;
    private OutboxMetrics metrics;
    private OutboxConfig config;
    private OutboxProcessor outboxProcessor;

    @BeforeEach
    void setUp() {
        registry = new SimpleMeterRegistry();
        metrics = new OutboxMetrics(registry);
        SmallRyeConfig smallRyeConfig = new SmallRyeConfigBuilder().withMapping(OutboxConfig.class).build();
        config = smallRyeConfig.getConfigMapping(OutboxConfig.class);
        this.outboxProcessor = new OutboxProcessor(new OutboxRepositoryMock(),
                new OutboxEventPublisherMock(),
                config,
                metrics,
                InstanceMocks.getOutboxDeadEvent(),
                InstanceMocks.getLockRecoverable(),
                InstanceMocks.getStaleLockRelease());
    }

    @Test
    void givenCorrectEvents_whenProcessingOutboxAsync_thenAllEventsWithinTImeRange(){
        Instant before = Instant.now();
        outboxProcessor.processOutbox();
        Instant after = Instant.now();
        long diff = Duration.between(before, after).toMillis();

        Assertions.assertTrue(diff > 200L && diff < 1800L);
    }
}
