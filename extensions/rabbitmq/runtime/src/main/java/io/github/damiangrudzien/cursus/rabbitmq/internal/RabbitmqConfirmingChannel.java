package io.github.damiangrudzien.cursus.rabbitmq.internal;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.AlreadyClosedException;
import com.rabbitmq.client.BuiltinExchangeType;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.Return;
import com.rabbitmq.client.ShutdownSignalException;
import com.rabbitmq.client.impl.ForgivingExceptionHandler;
import com.rabbitmq.client.impl.nio.NioParams;
import io.github.damiangrudzien.cursus.core.config.OutboxConfig;
import io.github.damiangrudzien.cursus.core.spi.OutboxPublishException;
import io.github.damiangrudzien.cursus.rabbitmq.OutboxRabbitmqConfig;
import io.quarkus.arc.properties.IfBuildProperty;
import jakarta.annotation.PreDestroy;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.jboss.logging.Logger;

import javax.net.ssl.SSLContext;
import java.io.IOException;
import java.net.URISyntaxException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentNavigableMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.TimeoutException;

/**
 * The publisher's one connection and one channel in confirm mode. A publish returns a future:
 * {@code basic.ack} completes it, while {@code basic.nack}, a {@code basic.return} of a mandatory
 * message (always sent before that message's ack) and a closed channel fail it.
 * <p>
 * Connects lazily and reconnects on the next publish, never in the background: the client's
 * automatic recovery re-publishes nothing and restarts the delivery tags. The client runs in NIO
 * mode, where a write gives up after a timeout, because a blocking write would hold the scheduler
 * thread on a frozen broker until the heartbeat declares it dead. While the broker blocks the
 * connection (a memory or disk alarm), a publish fails at once. Publishing is serialized on one
 * lock, as a channel is not thread-safe.
 */
@ApplicationScoped
@IfBuildProperty(name = "quarkus.cursus.publisher.type", stringValue = "rabbitmq")
public class RabbitmqConfirmingChannel {

    private static final Logger log = Logger.getLogger(RabbitmqConfirmingChannel.class);

    private final OutboxRabbitmqConfig config;
    private final ConnectionFactory factory;
    private final Object lock = new Object();

    // Outstanding publishes by delivery tag (confirms refer to tags, "multiple" to all up to one)
    // and by message id (a return carries only the message's properties).
    private final ConcurrentNavigableMap<Long, Pending> byTag = new ConcurrentSkipListMap<>();
    private final Map<String, Pending> byMessageId = new ConcurrentHashMap<>();

    private Connection connection;
    private Channel channel;
    private volatile String blockedReason;

    private static final class Pending {
        final String messageId;
        final CompletableFuture<Void> future = new CompletableFuture<>();
        volatile String returned;

        Pending(String messageId) {
            this.messageId = messageId;
        }
    }

    @Inject
    public RabbitmqConfirmingChannel(OutboxRabbitmqConfig config, OutboxConfig outboxConfig) {
        this.config = config;
        this.factory = connectionFactory(config, outboxConfig.publish().timeout());
    }

    static ConnectionFactory connectionFactory(OutboxRabbitmqConfig config, Duration publishTimeout) {
        ConnectionFactory factory = new ConnectionFactory();
        try {
            factory.setUri(config.uri());
        } catch (URISyntaxException e) {
            // Neither the cause nor its message: both quote the whole URI, password included.
            throw new IllegalStateException("quarkus.cursus.rabbitmq.uri is not a valid AMQP URI: "
                    + e.getReason() + " at index " + e.getIndex());
        } catch (Exception e) {
            // Same here: a decoding error can quote part of the user info.
            throw new IllegalStateException("quarkus.cursus.rabbitmq.uri is not a valid AMQP URI ("
                    + e.getClass().getSimpleName() + "); expected amqp[s]://user:password@host:port/vhost");
        }
        if (config.uri().startsWith("amqps:")) {
            // setUri's amqps default trusts every certificate.
            try {
                factory.useSslProtocol(SSLContext.getDefault());
            } catch (Exception e) {
                throw new IllegalStateException("Cannot set up TLS for quarkus.cursus.rabbitmq.uri", e);
            }
            factory.enableHostnameVerification();
        }
        int timeoutMillis = (int) Math.min(Integer.MAX_VALUE, publishTimeout.toMillis());
        factory.setConnectionTimeout(timeoutMillis);
        factory.setHandshakeTimeout(timeoutMillis);
        factory.setChannelRpcTimeout(timeoutMillis);
        factory.useNio();
        NioParams nio = new NioParams();
        // Per frame, and a message has at least three.
        nio.setWriteEnqueuingTimeoutInMs(Math.max(100, timeoutMillis / 3));
        factory.setNioParams(nio);
        factory.setAutomaticRecoveryEnabled(false);
        factory.setTopologyRecoveryEnabled(false);
        factory.setExceptionHandler(new ForgivingExceptionHandler() {
            // ERROR by default, while for the outbox it is a broker outage it handles.
            @Override
            public void handleUnexpectedConnectionDriverException(Connection conn, Throwable exception) {
                log.warnf("Outbox RabbitMQ connection lost: %s", exception.toString());
            }
        });
        return factory;
    }

    /**
     * Publishes one message; the future completes once the broker confirmed it.
     *
     * @throws OutboxPublishException if there is no usable channel (broker unreachable, connection
     *         blocked by the broker, exchange declaration refused) - nothing was sent
     */
    public CompletableFuture<Void> publish(String messageId, String exchange, String routingKey, boolean mandatory,
                                           AMQP.BasicProperties properties, byte[] body) {
        String blocked = blockedReason;
        if (blocked != null) {
            throw new OutboxPublishException("RabbitMQ is blocking the publisher's connection (" + blocked
                    + "); event " + messageId + " not sent");
        }
        synchronized (lock) {
            Channel ch = openChannel();
            long tag = ch.getNextPublishSeqNo();
            Pending pending = new Pending(messageId);
            byTag.put(tag, pending);
            byMessageId.put(messageId, pending);
            try {
                ch.basicPublish(exchange, routingKey, mandatory, properties, body);
            } catch (IOException | AlreadyClosedException e) {
                byTag.remove(tag);
                byMessageId.remove(messageId, pending);
                // A write that gave up may have queued part of the frames, so the connection can't
                // be trusted any more. The next publish reconnects.
                abort();
                throw new OutboxPublishException("RabbitMQ publish failed for event " + messageId, e);
            }
            return pending.future;
        }
    }

    private Channel openChannel() {
        if (channel != null && channel.isOpen()) {
            return channel;
        }
        try {
            if (connection == null || !connection.isOpen()) {
                // A connection that closed while blocked never gets its "unblocked".
                blockedReason = null;
                connection = factory.newConnection(config.connectionName());
                connection.addBlockedListener(reason -> {
                    log.warnf("RabbitMQ blocked the outbox publisher's connection: %s", reason);
                    blockedReason = reason;
                }, () -> {
                    log.info("RabbitMQ unblocked the outbox publisher's connection");
                    blockedReason = null;
                });
            }
            Channel ch = connection.createChannel();
            ch.confirmSelect();
            ch.addConfirmListener((tag, multiple) -> confirmed(tag, multiple, null),
                    (tag, multiple) -> confirmed(tag, multiple, "nacked by the broker"));
            ch.addReturnListener(this::returned);
            ch.addShutdownListener(this::closed);
            if (config.declareExchange() && !config.exchange().isEmpty()) {
                ch.exchangeDeclare(config.exchange(), BuiltinExchangeType.valueOf(config.exchangeType().name()), true);
            }
            channel = ch;
            return ch;
        } catch (IOException | TimeoutException | ShutdownSignalException e) {
            throw new OutboxPublishException("Cannot open a RabbitMQ channel at " + safeUri() + ": " + e.getMessage(), e);
        }
    }

    private void confirmed(long tag, boolean multiple, String nack) {
        List<Pending> done = new ArrayList<>();
        if (multiple) {
            ConcurrentNavigableMap<Long, Pending> upTo = byTag.headMap(tag, true);
            done.addAll(upTo.values());
            upTo.clear();
        } else {
            Pending pending = byTag.remove(tag);
            if (pending != null) {
                done.add(pending);
            }
        }
        for (Pending pending : done) {
            byMessageId.remove(pending.messageId, pending);
            if (nack != null) {
                pending.future.completeExceptionally(new OutboxPublishException(
                        "RabbitMQ " + nack + " for event " + pending.messageId));
            } else if (pending.returned != null) {
                pending.future.completeExceptionally(new OutboxPublishException(
                        "RabbitMQ returned event " + pending.messageId + " as unroutable: " + pending.returned));
            } else {
                pending.future.complete(null);
            }
        }
    }

    private void returned(Return message) {
        String messageId = message.getProperties() != null ? message.getProperties().getMessageId() : null;
        Pending pending = messageId != null ? byMessageId.get(messageId) : null;
        if (pending != null) {
            pending.returned = message.getReplyCode() + " " + message.getReplyText() + " (exchange '"
                    + message.getExchange() + "', routing key '" + message.getRoutingKey() + "')";
        }
    }

    private void closed(ShutdownSignalException cause) {
        if (cause.isHardError()) {
            blockedReason = null; // the connection is gone, and its block with it
        }
        List<Pending> lost = new ArrayList<>(byTag.values());
        byTag.clear();
        for (Pending pending : lost) {
            byMessageId.remove(pending.messageId, pending);
            pending.future.completeExceptionally(new OutboxPublishException(
                    "RabbitMQ channel closed before event " + pending.messageId + " was confirmed: "
                            + cause.getMessage(), cause));
        }
        if (!lost.isEmpty() && !cause.isInitiatedByApplication()) {
            log.warnf("RabbitMQ channel closed with %s unconfirmed outbox event(s): %s", lost.size(), cause.getMessage());
        }
    }

    private void abort() {
        Connection c = connection;
        if (c != null) {
            c.abort(1000);
        }
        channel = null;
        connection = null;
        blockedReason = null;
    }

    // The URI without its user info, for messages.
    private String safeUri() {
        return factory.getHost() + ":" + factory.getPort() + factory.getVirtualHost();
    }

    @PreDestroy
    void close() {
        synchronized (lock) {
            Duration timeout = config.closeTimeout();
            try {
                if (channel != null && channel.isOpen()) {
                    channel.waitForConfirms(timeout.toMillis());
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (TimeoutException | RuntimeException e) {
                log.warnf("Outbox RabbitMQ confirms still outstanding after %s at shutdown: %s", timeout, e.getMessage());
            }
            try {
                if (connection != null && connection.isOpen()) {
                    connection.close((int) Math.min(Integer.MAX_VALUE, timeout.toMillis()));
                }
            } catch (IOException | RuntimeException e) {
                log.warnf("Outbox RabbitMQ connection did not close cleanly: %s", e.getMessage());
            }
        }
    }
}
