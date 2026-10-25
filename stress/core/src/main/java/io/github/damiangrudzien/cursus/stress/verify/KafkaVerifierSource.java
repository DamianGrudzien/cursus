package io.github.damiangrudzien.cursus.stress.verify;

import io.github.damiangrudzien.cursus.kafka.KafkaOutboxEventPublisher;
import io.github.damiangrudzien.cursus.stress.shop.Shop;
import io.github.damiangrudzien.cursus.stress.shop.StressEvents;
import io.quarkus.arc.properties.IfBuildProperty;
import jakarta.enterprise.context.ApplicationScoped;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.jboss.logging.Logger;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

/**
 * The verifier on Kafka: a raw {@link KafkaConsumer} with manual commits (not the producer side's
 * config or any library code) over the shop's topics, created up front with enough partitions.
 */
@ApplicationScoped
@IfBuildProperty(name = "stress.broker", stringValue = "kafka", enableIfMissing = true)
public class KafkaVerifierSource implements VerifierSource {

    private static final Logger log = Logger.getLogger(KafkaVerifierSource.class);

    @ConfigProperty(name = "stress.verifier.topic-partitions")
    int topicPartitions;

    // 3 on the production-like Kafka cluster (KAFKA_TOPOLOGY=kafka-cluster).
    @ConfigProperty(name = "stress.verifier.topic-replication-factor", defaultValue = "1")
    short replicationFactor;

    @ConfigProperty(name = "quarkus.cursus.kafka.producer.bootstrap-servers")
    String bootstrapServers;

    private KafkaConsumer<String, String> consumer;
    private ConsumerRecords<String, String> last;

    @Override
    public void open(BooleanSupplier running) {
        ensureTopics(running);
        consumer = new KafkaConsumer<>(consumerProperties());
        consumer.subscribe(Shop.TOPICS);
    }

    @Override
    public List<ReceivedEvent> poll(Duration timeout) {
        try {
            last = consumer.poll(timeout);
        } catch (WakeupException e) {
            return List.of();
        }
        List<ReceivedEvent> batch = new ArrayList<>(last.count());
        for (ConsumerRecord<String, String> record : last) {
            ReceivedEvent parsed = parse(record);
            if (parsed != null) {
                batch.add(parsed);
            }
        }
        return batch;
    }

    @Override
    public void commit() {
        consumer.commitSync();
    }

    @Override
    public void rewind() {
        for (TopicPartition partition : last.partitions()) {
            consumer.seek(partition, last.records(partition).get(0).offset());
        }
    }

    @Override
    public void wakeup() {
        KafkaConsumer<String, String> c = consumer;
        if (c != null) {
            c.wakeup();
        }
    }

    @Override
    public void close() {
        if (consumer != null) {
            consumer.close();
        }
    }

    private ReceivedEvent parse(ConsumerRecord<String, String> record) {
        String eventId = header(record, KafkaOutboxEventPublisher.HEADER_EVENT_ID);
        String aggregateType = header(record, KafkaOutboxEventPublisher.HEADER_AGGREGATE_TYPE);
        String seq = header(record, StressEvents.HEADER_SEQ);
        String createdAt = header(record, StressEvents.HEADER_CREATED_AT_MS);
        if (eventId == null || aggregateType == null || seq == null || createdAt == null) {
            log.warnf("Skipping record without outbox headers: %s-%s@%s", record.topic(), record.partition(), record.offset());
            return null;
        }
        return new ReceivedEvent(record.topic(), record.partition(), record.offset(), eventId, aggregateType,
                record.key(), Long.parseLong(seq), Long.parseLong(createdAt));
    }

    private static String header(ConsumerRecord<String, String> record, String name) {
        Header header = record.headers().lastHeader(name);
        return header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }

    // Created up front with enough partitions: auto-created topics get the broker default
    // (often 1), which would hide any cross-partition behaviour.
    private void ensureTopics(BooleanSupplier running) {
        while (running.getAsBoolean()) {
            try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers))) {
                Set<String> existing = admin.listTopics().names().get(10, TimeUnit.SECONDS);
                List<NewTopic> missing = Shop.TOPICS.stream()
                        .filter(t -> !existing.contains(t))
                        .map(t -> new NewTopic(t, topicPartitions, replicationFactor))
                        .toList();
                if (!missing.isEmpty()) {
                    admin.createTopics(missing).all().get(10, TimeUnit.SECONDS);
                    log.infof("Created topics %s", missing);
                }
                return;
            } catch (ExecutionException e) {
                if (e.getCause() instanceof TopicExistsException) {
                    return;
                }
                log.warnf("Cannot create verifier topics yet: %s", e.getMessage());
            } catch (Exception e) {
                log.warnf("Cannot create verifier topics yet: %s", e.getMessage());
            }
            sleep(2000);
        }
    }

    private Properties consumerProperties() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "stress-verifier");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 1000);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        return props;
    }

    static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
