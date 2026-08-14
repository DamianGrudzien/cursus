package io.github.quarkusoutbox.mongodb;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.*;
import io.github.quarkusoutbox.core.model.OutboxEvent;
import io.github.quarkusoutbox.core.model.OutboxEventStatus;
import io.github.quarkusoutbox.core.serialization.OutboxHeadersSerializer;
import io.github.quarkusoutbox.core.spi.OutboxRepository;
import io.github.quarkusoutbox.core.spi.StaleLockRecoverable;
import io.quarkus.runtime.StartupEvent;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.inject.Inject;
import lombok.extern.slf4j.Slf4j;
import org.bson.Document;
import org.eclipse.microprofile.config.inject.ConfigProperty;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.UUID;

/**
 * MongoDB-based implementation of {@link OutboxRepository} safe for multi-instance deployments.
 *
 * <h2>Multi-instance safety</h2>
 * Uses atomic {@code findOneAndUpdate} to claim documents — only one instance wins per document.
 * Lease-based recovery handles crashed instances via {@link #recoverStaleLocks()}.
 *
 * <h2>Header serialization</h2>
 * Headers are stored as a native MongoDB sub-document (BSON map).
 * The {@link OutboxHeadersSerializer} is used for reading legacy rows that stored headers
 * as a JSON string or {@code key=value;} format.
 *
 * <h2>Configuration</h2>
 * <pre>
 * outbox.mongodb.database=mydb
 * outbox.mongodb.collection=outbox_events        # default: outbox_events
 * outbox.mongodb.lease-duration-seconds=30       # default: 30
 * </pre>
 */
@Slf4j
@ApplicationScoped
public class MongoOutboxRepository implements OutboxRepository, StaleLockRecoverable {

    // -------------------------------------------------------------------------
    // Field name constants
    // -------------------------------------------------------------------------

    private static final String F_ID             = "_id";
    private static final String F_EVENT_TYPE     = "eventType";
    private static final String F_AGGREGATE_TYPE = "aggregateType";
    private static final String F_AGGREGATE_ID   = "aggregateId";
    private static final String F_PAYLOAD        = "payload";
    private static final String F_HEADERS        = "headers";
    private static final String F_STATUS         = "status";
    private static final String F_RETRY_COUNT    = "retryCount";
    private static final String F_LAST_ERROR     = "lastError";
    private static final String F_CREATED_AT     = "createdAt";
    private static final String F_PUBLISHED_AT   = "publishedAt";
    private static final String F_LOCKED_UNTIL   = "lockedUntil";
    private static final String F_LOCKED_BY      = "lockedBy";

    // -------------------------------------------------------------------------
    // Configuration
    // -------------------------------------------------------------------------

    @ConfigProperty(name = "outbox.mongodb.database")
    String database;

    @ConfigProperty(name = "outbox.mongodb.collection", defaultValue = "outbox_events")
    String collectionName;

    @ConfigProperty(name = "outbox.mongodb.lease-duration-seconds", defaultValue = "30")
    int leaseDurationSeconds;

    // -------------------------------------------------------------------------
    // Fields
    // -------------------------------------------------------------------------

    private final String instanceId = UUID.randomUUID().toString();

    private final MongoClient mongoClient;
    private final OutboxHeadersSerializer headersSerializer;

    @Inject
    public MongoOutboxRepository(MongoClient mongoClient,
                                 OutboxHeadersSerializer headersSerializer) {
        this.mongoClient = mongoClient;
        this.headersSerializer = headersSerializer;
    }

    void onStart(@Observes StartupEvent event) {
        log.info("Initializing MongoDB outbox indexes (instanceId={})...", instanceId);
        createIndexes();
    }

    // -------------------------------------------------------------------------
    // OutboxRepository implementation
    // -------------------------------------------------------------------------

    @Override
    public void save(OutboxEvent event) {
        collection().insertOne(toDocument(event));
    }

    @Override
    public List<OutboxEvent> findPendingEvents(int batchSize) {
        return claimDocuments(
                Filters.eq(F_STATUS, OutboxEventStatus.PENDING.name()),
                batchSize
        );
    }

    @Override
    public List<OutboxEvent> findFailedEvents(int batchSize, int maxRetryCount) {
        return claimDocuments(
                Filters.and(
                        Filters.eq(F_STATUS, OutboxEventStatus.FAILED.name()),
                        Filters.lt(F_RETRY_COUNT, maxRetryCount)
                ),
                batchSize
        );
    }

    @Override
    public void update(OutboxEvent event) {
        List<org.bson.conversions.Bson> updates = new ArrayList<>();
        updates.add(Updates.set(F_STATUS, event.getStatus().name()));
        updates.add(Updates.set(F_RETRY_COUNT, event.getRetryCount()));
        updates.add(Updates.set(F_LAST_ERROR, event.getLastError()));
        updates.add(Updates.unset(F_LOCKED_UNTIL));
        updates.add(Updates.unset(F_LOCKED_BY));

        if (event.getPublishedAt() != null) {
            updates.add(Updates.set(F_PUBLISHED_AT, Date.from(event.getPublishedAt())));
        } else {
            updates.add(Updates.unset(F_PUBLISHED_AT));
        }

        collection().updateOne(Filters.eq(F_ID, event.getId()), Updates.combine(updates));
    }

    @Override
    public int deletePublishedOlderThan(int olderThanDays) {
        Date cutoff = Date.from(Instant.now().minusSeconds((long) olderThanDays * 86400));
        var result = collection().deleteMany(
                Filters.and(
                        Filters.eq(F_STATUS, OutboxEventStatus.PUBLISHED.name()),
                        Filters.lt(F_PUBLISHED_AT, cutoff)
                )
        );
        return (int) result.getDeletedCount();
    }

    @Override
    public long recoverStaleLocks() {
        Date now = Date.from(Instant.now());
        var result = collection().updateMany(
                Filters.and(
                        Filters.eq(F_STATUS, "PROCESSING"),
                        Filters.lt(F_LOCKED_UNTIL, now)
                ),
                Updates.combine(
                        Updates.set(F_STATUS, OutboxEventStatus.PENDING.name()),
                        Updates.unset(F_LOCKED_UNTIL),
                        Updates.unset(F_LOCKED_BY)
                )
        );
        long count = result.getModifiedCount();
        if (count > 0) {
            log.warn("Recovered {} stale-locked outbox document(s) back to PENDING (instanceId={}).",
                    count, instanceId);
        }
        return count;
    }

    // -------------------------------------------------------------------------
    // Internal — atomic claim
    // -------------------------------------------------------------------------

    private List<OutboxEvent> claimDocuments(org.bson.conversions.Bson eligibilityFilter,
                                              int batchSize) {
        if (batchSize <= 0) return List.of();

        Date leaseExpiry = Date.from(Instant.now().plusSeconds(leaseDurationSeconds));

        org.bson.conversions.Bson claimUpdate = Updates.combine(
                Updates.set(F_STATUS, "PROCESSING"),
                Updates.set(F_LOCKED_UNTIL, leaseExpiry),
                Updates.set(F_LOCKED_BY, instanceId)
        );

        FindOneAndUpdateOptions options = new FindOneAndUpdateOptions()
                .sort(Sorts.ascending(F_CREATED_AT))
                .returnDocument(ReturnDocument.AFTER);

        List<OutboxEvent> claimed = new ArrayList<>();
        for (int i = 0; i < batchSize; i++) {
            Document doc = collection().findOneAndUpdate(eligibilityFilter, claimUpdate, options);
            if (doc == null) break;
            claimed.add(fromDocument(doc));
        }

        if (!claimed.isEmpty()) {
            log.debug("Claimed {} document(s) for processing (instanceId={}).",
                    claimed.size(), instanceId);
        }
        return claimed;
    }

    // -------------------------------------------------------------------------
    // Index creation
    // -------------------------------------------------------------------------

    private void createIndexes() {
        collection().createIndex(
                Indexes.compoundIndex(Indexes.ascending(F_STATUS), Indexes.ascending(F_CREATED_AT)),
                new IndexOptions().name("idx_outbox_status_created")
        );
        collection().createIndex(
                Indexes.compoundIndex(Indexes.ascending(F_STATUS), Indexes.ascending(F_LOCKED_UNTIL)),
                new IndexOptions().name("idx_outbox_status_locked_until")
        );
    }

    // -------------------------------------------------------------------------
    // Document mapping
    // -------------------------------------------------------------------------

    private Document toDocument(OutboxEvent event) {
        Document doc = new Document();
        doc.put(F_ID,             event.getId());
        doc.put(F_EVENT_TYPE,     event.getEventType());
        doc.put(F_AGGREGATE_TYPE, event.getAggregateType());
        doc.put(F_AGGREGATE_ID,   event.getAggregateId());
        doc.put(F_PAYLOAD,        event.getPayload());
        // Headers stored as BSON sub-document (native map) — no serialization needed
        doc.put(F_HEADERS,        event.getHeaders());
        doc.put(F_STATUS,         event.getStatus().name());
        doc.put(F_RETRY_COUNT,    event.getRetryCount());
        doc.put(F_LAST_ERROR,     event.getLastError());
        doc.put(F_CREATED_AT,     Date.from(event.getCreatedAt()));
        return doc;
    }

    @SuppressWarnings("unchecked")
    private OutboxEvent fromDocument(Document doc) {
        Date publishedAt = doc.getDate(F_PUBLISHED_AT);

        // Headers may be stored as BSON map (new) or String (legacy migration)
        Object rawHeaders = doc.get(F_HEADERS);
        var headers = resolveHeaders(rawHeaders);

        return OutboxEvent.builder()
                .id(doc.getString(F_ID))
                .eventType(doc.getString(F_EVENT_TYPE))
                .aggregateType(doc.getString(F_AGGREGATE_TYPE))
                .aggregateId(doc.getString(F_AGGREGATE_ID))
                .payload(doc.getString(F_PAYLOAD))
                .headers(headers)
                .status(OutboxEventStatus.valueOf(doc.getString(F_STATUS)))
                .retryCount(doc.getInteger(F_RETRY_COUNT, 0))
                .lastError(doc.getString(F_LAST_ERROR))
                .createdAt(doc.getDate(F_CREATED_AT).toInstant())
                .publishedAt(publishedAt != null ? publishedAt.toInstant() : null)
                .build();
    }

    /**
     * Resolves headers regardless of storage format:
     * <ul>
     *   <li>BSON Document / Map (new) → cast directly</li>
     *   <li>String (legacy: JSON or key=value;) → delegate to {@link OutboxHeadersSerializer}</li>
     *   <li>null → empty map</li>
     * </ul>
     */
    @SuppressWarnings("unchecked")
    private java.util.Map<String, String> resolveHeaders(Object raw) {
        if (raw == null) {
            return java.util.Collections.emptyMap();
        }
        if (raw instanceof java.util.Map<?, ?> map) {
            return java.util.Collections.unmodifiableMap((java.util.Map<String, String>) map);
        }
        if (raw instanceof String str) {
            log.debug("Reading headers stored as String (legacy format), delegating to serializer.");
            return headersSerializer.deserialize(str);
        }
        log.warn("Unexpected headers type in MongoDB document: {}. Returning empty map.", raw.getClass());
        return java.util.Collections.emptyMap();
    }

    private MongoCollection<Document> collection() {
        return mongoClient.getDatabase(database).getCollection(collectionName);
    }
}
