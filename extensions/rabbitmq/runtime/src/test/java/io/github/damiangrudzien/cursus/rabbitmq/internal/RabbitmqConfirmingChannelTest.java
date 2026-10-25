package io.github.damiangrudzien.cursus.rabbitmq.internal;

import io.github.damiangrudzien.cursus.rabbitmq.OutboxRabbitmqConfig;
import io.smallrye.config.SmallRyeConfigBuilder;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RabbitmqConfirmingChannelTest {

    // An invalid URI must not end up in the startup log with its password: URISyntaxException and
    // the client's decoding errors quote the input.
    @ParameterizedTest
    @ValueSource(strings = {
            "amqp://user:s3cr3t pass@broker:5672/%2F",
            "amqps://user:s3cr3t@bro ker/",
            "amqp://user:s3cr3t%zz@broker/"})
    void givenAnInvalidUri_thenTheFailureNeverContainsThePassword(String uri) {
        OutboxRabbitmqConfig config = new SmallRyeConfigBuilder()
                .withMapping(OutboxRabbitmqConfig.class)
                .withDefaultValue("quarkus.cursus.rabbitmq.uri", uri)
                .build()
                .getConfigMapping(OutboxRabbitmqConfig.class);

        assertThatThrownBy(() -> RabbitmqConfirmingChannel.connectionFactory(config, Duration.ofSeconds(10)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("quarkus.cursus.rabbitmq.uri")
                .hasNoCause()
                .satisfies(e -> assertThat(e.getMessage()).doesNotContain("s3cr3t"));
    }
}
