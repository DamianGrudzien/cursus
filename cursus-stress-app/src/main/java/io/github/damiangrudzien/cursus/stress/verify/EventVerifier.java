package io.github.damiangrudzien.cursus.stress.verify;

import io.github.damiangrudzien.cursus.kafka.KafkaOutboxEventPublisher;
import io.github.damiangrudzien.cursus.stress.shop.DomainEventPublisher;
import io.github.damiangrudzien.cursus.stress.shop.InventoryService;
import io.github.damiangrudzien.cursus.stress.shop.OrderService;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.quarkus.runtime.ShutdownEvent;
import io.quarkus.runtime.StartupEvent;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.inject.Inject;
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

/**
 * Independent downstream consumer: reads every topic the app publishes to and records each
 * delivery through {@link VerifierStore}, so the report can compare what the outbox claims it
 * published with what actually arrived on Kafka. Deliberately uses a raw {@link KafkaConsumer}
 * with manual commits (not the producer side's config or any library code) to stay an
 * unbiased observer.
 */
@ApplicationScoped
public class EventVerifier {

    private static final Logger log = Logger.getLogger(EventVerifier.class);

    public static final Set<String> TOPICS = Set.of(OrderService.TOPIC, InventoryService.TOPIC);

    @ConfigProperty(name = "stress.verifier.enabled")
    boolean enabled;

    @ConfigProperty(name = "stress.verifier.topic-partitions")
    int topicPartitions;

    @ConfigProperty(name = "quarkus.cursus.kafka.producer.bootstrap-servers")
    String bootstrapServers;

    @Inject
    VerifierStore store;

    @Inject
    MeterRegistry registry;

    private volatile boolean running;
    private volatile KafkaConsumer<String, String> consumer;
    private Thread thread;

    void start(@Observes StartupEvent event) {
        if (!enabled) {
            log.info("Event verifier disabled on this replica");
            return;
        }
        running = true;
        thread = new Thread(this::run, "stress-verifier");
        thread.setDaemon(true);
        thread.start();
    }

    void stop(@Observes ShutdownEvent event) throws InterruptedException {
        running = false;
        KafkaConsumer<String, String> c = consumer;
        if (c != null) {
            c.wakeup();
        }
        if (thread != null) {
            thread.join(TimeUnit.SECONDS.toMillis(10));
        }
    }

    public boolean isEnabled() {
        return enabled;
    }

    private void run() {
        ensureTopics();
        Counter received = registry.counter("stress.verifier.records");
        Counter duplicates = registry.counter("stress.verifier.duplicates");
        Counter violations = registry.counter("stress.verifier.ordering.violations");

        try (KafkaConsumer<String, String> kafkaConsumer = new KafkaConsumer<>(consumerProperties())) {
            consumer = kafkaConsumer;
            kafkaConsumer.subscribe(TOPICS);
            while (running) {
                ConsumerRecords<String, String> records = kafkaConsumer.poll(Duration.ofMillis(500));
                if (records.isEmpty()) {
                    continue;
                }
                List<ReceivedEvent> batch = new ArrayList<>(records.count());
                for (ConsumerRecord<String, String> record : records) {
                    ReceivedEvent parsed = parse(record);
                    if (parsed != null) {
                        batch.add(parsed);
                    }
                }
                try {
                    VerifierStore.BatchResult result = store.store(batch);
                    received.increment(records.count());
                    duplicates.increment(result.duplicates());
                    violations.increment(result.orderingViolations());
                    kafkaConsumer.commitSync();
                } catch (RuntimeException e) {
                    log.warnf("Verifier could not store a batch, re-reading it: %s", e.getMessage());
                    for (TopicPartition partition : records.partitions()) {
                        kafkaConsumer.seek(partition, records.records(partition).get(0).offset());
                    }
                    sleep(1000);
                }
            }
        } catch (WakeupException e) {
            if (running) {
                throw e;
            }
        } finally {
            consumer = null;
        }
    }

    private ReceivedEvent parse(ConsumerRecord<String, String> record) {
        String eventId = header(record, KafkaOutboxEventPublisher.HEADER_EVENT_ID);
        String aggregateType = header(record, KafkaOutboxEventPublisher.HEADER_AGGREGATE_TYPE);
        String seq = header(record, DomainEventPublisher.HEADER_SEQ);
        String createdAt = header(record, DomainEventPublisher.HEADER_CREATED_AT_MS);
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
    private void ensureTopics() {
        while (running) {
            try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers))) {
                Set<String> existing = admin.listTopics().names().get(10, TimeUnit.SECONDS);
                List<NewTopic> missing = TOPICS.stream()
                        .filter(t -> !existing.contains(t))
                        .map(t -> new NewTopic(t, topicPartitions, (short) 1))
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

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
