package io.github.damiangrudzien.cursus.rabbitmq.internal;

import com.rabbitmq.client.ConnectionFactory;
import io.github.damiangrudzien.cursus.core.config.OutboxConfig;
import io.github.damiangrudzien.cursus.rabbitmq.OutboxRabbitmqConfig;
import io.smallrye.config.SmallRyeConfig;
import io.smallrye.config.SmallRyeConfigBuilder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;
import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RabbitmqConfirmingChannelTest {

    private static SmallRyeConfig configWithUri(String uri) {
        return new SmallRyeConfigBuilder()
                .withMapping(OutboxConfig.class)
                .withMapping(OutboxRabbitmqConfig.class)
                .withDefaultValue("quarkus.cursus.rabbitmq.uri", uri)
                .build();
    }

    // An invalid URI must not end up in the startup log with its password: URISyntaxException and
    // the client's own errors quote the input.
    @ParameterizedTest
    @ValueSource(strings = {
            "amqp://user:s3cr3t pass@broker:5672/%2F",
            "amqps://user:s3cr3t@bro ker/",
            "amqp://user:s3cr3t%zz@broker/",
            "http://user:s3cr3t@broker/"})
    void givenAnInvalidUri_thenTheFailureNeverContainsThePassword(String uri) {
        OutboxRabbitmqConfig config = configWithUri(uri).getConfigMapping(OutboxRabbitmqConfig.class);

        assertThatThrownBy(() -> RabbitmqConfirmingChannel.connectionFactory(config, Duration.ofSeconds(10)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("quarkus.cursus.rabbitmq.uri")
                .hasNoCause()
                .satisfies(e -> assertThat(e.getMessage()).doesNotContain("s3cr3t"));
    }

    /** TLS verifies the broker's hostname, whatever the case of the URI's scheme. */
    @ParameterizedTest
    @ValueSource(strings = {"amqps://user:pass@broker/%2F", "AMQPS://user:pass@broker/%2F"})
    @SuppressWarnings("deprecation") // getNioParams: the client's NIO mode, which the publisher uses
    void givenAnAmqpsUri_thenTheConnectionUsesTlsWithHostnameVerification(String uri) throws Exception {
        OutboxRabbitmqConfig config = configWithUri(uri).getConfigMapping(OutboxRabbitmqConfig.class);

        ConnectionFactory factory = RabbitmqConfirmingChannel.connectionFactory(config, Duration.ofSeconds(10));

        assertThat(factory.isSSL()).isTrue();
        SSLEngine engine = SSLContext.getDefault().createSSLEngine("broker", 5671);
        factory.getNioParams().getSslEngineConfigurator().configure(engine);
        assertThat(engine.getSSLParameters().getEndpointIdentificationAlgorithm()).isEqualTo("HTTPS");
    }

    @Test
    void givenANamedVirtualHost_thenMessagesNameItWithoutTheUserInfo() {
        SmallRyeConfig config = configWithUri("amqp://user:s3cr3t@broker:5673/prod");
        RabbitmqConfirmingChannel channel = new RabbitmqConfirmingChannel(
                config.getConfigMapping(OutboxRabbitmqConfig.class), config.getConfigMapping(OutboxConfig.class));

        assertThat(channel.safeUri()).isEqualTo("broker:5673 vhost 'prod'");
    }
}
