package io.github.damiangrudzien.cursus.mongodb;

import com.mongodb.MongoCommandException;
import com.mongodb.MongoException;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.Accumulators;
import com.mongodb.client.model.Aggregates;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.FindOneAndUpdateOptions;
import com.mongodb.client.model.Indexes;
import com.mongodb.client.model.Projections;
import com.mongodb.client.model.ReturnDocument;
import com.mongodb.client.model.Sorts;
import com.mongodb.client.model.UpdateOneModel;
import com.mongodb.client.model.Updates;
import com.mongodb.client.result.UpdateResult;
import io.github.damiangrudzien.cursus.core.config.OutboxConfig;
import io.github.damiangrudzien.cursus.core.model.OutboxEvent;
import io.github.damiangrudzien.cursus.core.model.OutboxEventStatus;
import io.github.damiangrudzien.cursus.core.spi.OutboxAdministration;
import io.github.damiangrudzien.cursus.core.spi.OutboxBacklogStats;
import io.github.damiangrudzien.cursus.core.spi.OutboxPersistenceException;
import io.github.damiangrudzien.cursus.core.spi.OutboxRepository;
import io.github.damiangrudzien.cursus.core.spi.OutboxStatsProvider;
import io.github.damiangrudzien.cursus.core.spi.StaleLockRecoverable;
import io.github.damiangrudzien.cursus.core.spi.StaleLockRelease;
import io.quarkus.arc.properties.IfBuildProperty;
import io.quarkus.mongodb.runtime.MongoClientBeanUtil;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.eclipse.microprofile.config.Config;
import org.eclipse.microprofile.config.ConfigProvider;
import org.jboss.logging.Logger;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/**
 * {@link OutboxRepository} on a MongoDB replica set, with the optional SPIs for operators,
 * statistics and leases. A replica set, because a claim needs multi-document transactions.
 * <p>
 * MongoDB takes no part in JTA, so {@link #save} throws: the entry point is
 * {@code MongoOutboxService.publish(event, session)}, in the caller's transaction.
 * <p>
 * A claim runs in the library's own transaction: it walks the PENDING events oldest first, skips
 * blocked aggregates, takes the earliest events of the others by {@code seq} and leases them. Two
 * instances claiming one event both write it, so one gets a {@code WriteConflict} and
 * {@code withTransaction} retries its claim. An aggregate's place in that walk is its oldest
 * PENDING {@code createdAt}, which is not its head's when {@code createdAt} doesn't follow
 * {@code seq}.
 * <p>
 * An aggregate's order is {@code seq}, from a counter document per aggregate, incremented in the
 * caller's transaction. Two transactions publishing for one aggregate both write that counter, so
 * the second one is retried after the first committed: {@code seq} order is commit order. It
 * doesn't compare across aggregates.
 */
@ApplicationScoped
@IfBuildProperty(name = "quarkus.cursus.repository.type", stringValue = "mongodb")
public class MongoOutboxRepository
        implements OutboxRepository, StaleLockRecoverable, StaleLockRelease, OutboxStatsProvider, OutboxAdministration {

    private static final Logger log = Logger.getLogger(MongoOutboxRepository.class);

    // The database when the client configures none (quarkus.mongodb[."name"].database).
    private static final String DEFAULT_DATABASE = "outbox";

    // MongoClientBeanUtil's name of the default client.
    private static final String DEFAULT_CLIENT_NAME = "<default>";

    // The server's error code for creating a collection that already exists.
    private static final int NAMESPACE_EXISTS = 48;

    // A claim's walk reads chunks growing up to this, so that passing a long run of events yielding
    // nothing takes few round trips. It also bounds the $in lists built from a chunk, which stay
    // under the 16 MB command limit while aggregate ids average under 1 KB.
    private static final int MAX_WALK_CHUNK = 16_000;

    private final MongoClient mongoClient;
    private final OutboxConfig config;
    private final OutboxMongodbConfig mongoConfig;
    private final String databaseName;
    private final String instanceId = UUID.randomUUID().toString();

    // Package-private: the bean's dependencies are not API (CDI needs no public constructor).
    @Inject
    MongoOutboxRepository(OutboxMongodbBuildTimeConfig buildTimeConfig, OutboxConfig config,
                          OutboxMongodbConfig mongoConfig) {
        this(MongoClientBeanUtil.mongoClientInstance(clientName(buildTimeConfig)).get(), config, mongoConfig,
                databaseName(buildTimeConfig.client()));
    }

    // Looked up by name because config chooses the client; the deployment step makes sure its bean exists.
    private static String clientName(OutboxMongodbBuildTimeConfig buildTimeConfig) {
        return buildTimeConfig.client().orElse(DEFAULT_CLIENT_NAME);
    }

    // By the public property name: the Mongo extension's config classes aren't API. A named client's
    // key may be written with or without quotes, and the lookup tells the two apart.
    private static String databaseName(Optional<String> clientName) {
        Config config = ConfigProvider.getConfig();
        List<String> keys = clientName
                .map(name -> List.of("quarkus.mongodb.\"" + name + "\".database",
                        "quarkus.mongodb." + name + ".database"))
                .orElse(List.of("quarkus.mongodb.database"));
        return keys.stream()
                .map(key -> config.getOptionalValue(key, String.class))
                .flatMap(Optional::stream)
                .findFirst()
                .orElse(DEFAULT_DATABASE);
    }

    // For the tests: a repository on a given client and database.
    MongoOutboxRepository(MongoClient mongoClient, OutboxConfig config, OutboxMongodbConfig mongoConfig,
                          String databaseName) {
        this.mongoClient = mongoClient;
        this.config = config;
        this.mongoConfig = mongoConfig;
        this.databaseName = databaseName;
    }

    private MongoDatabase database() {
        return mongoClient.getDatabase(databaseName);
    }

    private MongoCollection<Document> collection() {
        return database().getCollection(mongoConfig.collectionName());
    }

    private MongoCollection<Document> countersCollection() {
        return database().getCollection(countersCollectionName());
    }

    private String countersCollectionName() {
        return mongoConfig.collectionName() + "_counters";
    }

    /**
     * Creates the collections and indexes if missing. Runs once at startup.
     */
    public void createCollectionIfNotExists() {
        MongoDatabase db = database();
        String name = mongoConfig.collectionName();
        Set<String> existing = db.listCollectionNames().into(new HashSet<>());
        if (!existing.contains(name)) {
            createCollection(db, name);
        }
        // Created up front: implicitly creating it inside the first publishing transactions
        // makes concurrent ones conflict on the collection's creation itself.
        if (!existing.contains(countersCollectionName())) {
            createCollection(db, countersCollectionName());
        }
        MongoCollection<Document> coll = db.getCollection(name);
        // The claim's walk (covered, no document fetch), status pages, DEAD cleanup.
        coll.createIndex(Indexes.ascending("status", "createdAt", "_id", "aggregateId"));
        // Per aggregate: is it blocked, its first PENDING event, a chain's next ones.
        coll.createIndex(Indexes.ascending("aggregateId", "status", "seq"));
        coll.createIndex(Indexes.ascending("status", "nextRetryAt"));
        coll.createIndex(Indexes.ascending("status", "publishedAt"));
        log.infof("Outbox MongoDB collection initialized (instanceId=%s).", instanceId);
    }

    // Instances starting together can all see it missing, and the losers get NamespaceExists.
    private static void createCollection(MongoDatabase db, String name) {
        try {
            db.createCollection(name);
        } catch (MongoCommandException e) {
            if (e.getErrorCode() != NAMESPACE_EXISTS) {
                throw e;
            }
        }
    }

    @Override
    public void save(OutboxEvent event) {
        throw new UnsupportedOperationException(
                "MongoOutboxRepository.save(OutboxEvent) cannot give this pattern's atomicity "
                        + "guarantee - MongoDB doesn't participate in JTA. Use "
                        + "MongoOutboxService.publish(event, session) inside your own "
                        + "ClientSession transaction instead.");
    }

    /**
     * Allocates {@code seq} and inserts the event, both in the caller's transaction. Not part of
     * {@link OutboxRepository}: {@code MongoOutboxService.publish} calls it. A
     * {@code TransientTransactionError} is rethrown as it is, because {@code withTransaction} only
     * retries on that exception.
     */
    void saveWithSession(OutboxEvent event, ClientSession session) {
        try {
            long seq = nextSeq(session, event.getAggregateId());
            collection().insertOne(session, toDocument(event, seq));
        } catch (MongoException e) {
            if (e.hasErrorLabel(MongoException.TRANSIENT_TRANSACTION_ERROR_LABEL)) {
                throw e;
            }
            throw new OutboxPersistenceException("Failed to save outbox event: " + event.getId(), e);
        } catch (RuntimeException e) {
            throw new OutboxPersistenceException("Failed to save outbox event: " + event.getId(), e);
        }
    }

    // Per aggregate: one global counter would make every pair of publishing transactions conflict.
    private long nextSeq(ClientSession session, String aggregateId) {
        Document result = countersCollection().findOneAndUpdate(session,
                Filters.eq("_id", aggregateId),
                Updates.inc("value", 1L),
                new FindOneAndUpdateOptions().upsert(true).returnDocument(ReturnDocument.AFTER));
        return result.getLong("value");
    }

    @Override
    public List<OutboxEvent> findPendingEvents(int batchSize) {
        return findPendingEvents(batchSize, 1);
    }

    @Override
    public List<OutboxEvent> findPendingEvents(int batchSize, int maxEventsPerAggregate) {
        if (batchSize <= 0) return List.of();
        try (ClientSession session = mongoClient.startSession()) {
            return session.withTransaction(() -> claimPending(session, batchSize, maxEventsPerAggregate));
        } catch (RuntimeException e) {
            throw new OutboxPersistenceException("Failed to claim pending outbox events", e, isTransientConflict(e));
        }
    }

    // withTransaction gave up retrying a conflict with another transaction: the next cycle can retry.
    private static boolean isTransientConflict(RuntimeException e) {
        return e instanceof MongoException mongo
                && mongo.hasErrorLabel(MongoException.TRANSIENT_TRANSACTION_ERROR_LABEL);
    }

    private List<OutboxEvent> claimPending(ClientSession session, int batchSize, int maxEventsPerAggregate) {
        List<String> blockingStatuses = config.ordering().deadBlocksAggregate()
                ? List.of(OutboxEventStatus.PROCESSING.name(), OutboxEventStatus.FAILED.name(), OutboxEventStatus.DEAD.name())
                : List.of(OutboxEventStatus.PROCESSING.name(), OutboxEventStatus.FAILED.name());
        List<String> heads = findHeads(session, batchSize, blockingStatuses);
        if (heads.isEmpty()) {
            return List.of();
        }

        // Heads first, so that a few hot aggregates can't crowd out cold ones; then each head's next
        // events, in head order, while capacity remains.
        int capacity = batchSize - heads.size();
        Map<String, List<String>> tails = capacity > 0 && maxEventsPerAggregate > 1
                ? findTails(session, heads, maxEventsPerAggregate - 1)
                : Map.of();
        List<String> selected = new ArrayList<>();
        for (String head : heads) {
            selected.add(head);
            List<String> tail = tails.getOrDefault(head, List.of());
            List<String> taken = tail.subList(0, Math.min(tail.size(), capacity));
            selected.addAll(taken);
            capacity -= taken.size();
        }
        return claim(session, selected);
    }

    // The events matching filter after last, in (createdAt, _id) order. The plain lower bound on
    // createdAt keeps the index range tight however the planner serves the $or.
    private static Bson after(Bson filter, Document last) {
        if (last == null) return filter;
        Date createdAt = last.getDate("createdAt");
        return Filters.and(filter, Filters.gte("createdAt", createdAt), Filters.or(
                Filters.gt("createdAt", createdAt),
                Filters.and(Filters.eq("createdAt", createdAt), Filters.gt("_id", last.getString("_id")))));
    }

    // The head ids of up to batchSize claimable aggregates, oldest createdAt first. PENDING events
    // are walked in chunks over a covering index, and only an aggregate seen for the first time costs
    // more: two queries per chunk ask which new aggregates are blocked and what their first PENDING
    // event is. So a claim costs about a batch, plus the index keys of the events in front of the
    // claimable ones. Checking per chunk also keeps the blocked set small: collected in one
    // distinct(), it fails past 16 MB, the size of the backlog a long broker outage leaves.
    private List<String> findHeads(ClientSession session, int batchSize, List<String> blockingStatuses) {
        List<String> heads = new ArrayList<>();
        Set<String> seen = new HashSet<>();
        Document last = null;
        int chunk = 2 * batchSize;
        while (heads.size() < batchSize) {
            List<Document> rows = collection()
                    .find(session, after(Filters.eq("status", OutboxEventStatus.PENDING.name()), last))
                    .projection(Projections.include("_id", "createdAt", "aggregateId"))
                    .sort(Sorts.ascending("createdAt", "_id"))
                    .limit(chunk)
                    .into(new ArrayList<>());
            if (rows.isEmpty()) break;
            last = rows.get(rows.size() - 1);

            List<String> fresh = new ArrayList<>();
            for (Document row : rows) {
                String aggregateId = row.getString("aggregateId");
                if (seen.add(aggregateId)) {
                    fresh.add(aggregateId);
                }
            }
            if (!fresh.isEmpty()) {
                addHeads(session, fresh, blockingStatuses, batchSize, heads);
            }
            if (rows.size() < chunk) break;
            chunk = Math.min(2 * chunk, MAX_WALK_CHUNK);
        }
        return heads;
    }

    // Appends, in the order given, the heads of those of aggregateIds that aren't blocked.
    private void addHeads(ClientSession session, List<String> aggregateIds, List<String> blockingStatuses,
                          int batchSize, List<String> heads) {
        Set<String> blocked = blockedAmong(session, aggregateIds, blockingStatuses);
        List<String> open = aggregateIds.stream().filter(id -> !blocked.contains(id)).toList();
        if (open.isEmpty()) return;

        Map<String, String> byAggregate = new HashMap<>();
        collection().aggregate(session, List.of(
                        Aggregates.match(Filters.and(
                                Filters.eq("status", OutboxEventStatus.PENDING.name()),
                                Filters.in("aggregateId", open))),
                        Aggregates.sort(Sorts.ascending("aggregateId", "seq")),
                        Aggregates.group("$aggregateId", Accumulators.first("headId", "$_id"))))
                .forEach(group -> byAggregate.put(group.getString("_id"), group.getString("headId")));
        for (String aggregateId : open) {
            String head = byAggregate.get(aggregateId);
            if (head != null && heads.size() < batchSize) {
                heads.add(head);
            }
        }
    }

    // Per head, the ids of up to limit PENDING events of its aggregate after it, in seq order:
    // one (aggregateId, status, seq) index range per head, however long the aggregate's backlog.
    private Map<String, List<String>> findTails(ClientSession session, List<String> heads, int limit) {
        Map<String, List<String>> tails = new HashMap<>();
        collection().aggregate(session, List.of(
                        Aggregates.match(Filters.in("_id", heads)),
                        new Document("$lookup", new Document("from", mongoConfig.collectionName())
                                .append("localField", "aggregateId")
                                .append("foreignField", "aggregateId")
                                .append("let", new Document("seq", "$seq"))
                                .append("pipeline", List.of(
                                        Aggregates.match(Filters.and(
                                                Filters.eq("status", OutboxEventStatus.PENDING.name()),
                                                Filters.expr(new Document("$gt", List.of("$seq", "$$seq"))))),
                                        Aggregates.sort(Sorts.ascending("seq")),
                                        Aggregates.limit(limit),
                                        Aggregates.project(Projections.include("_id"))))
                                .append("as", "tail")),
                        Aggregates.project(Projections.include("tail"))))
                .forEach(doc -> tails.put(doc.getString("_id"), doc.getList("tail", Document.class).stream()
                        .map(tailDoc -> tailDoc.getString("_id"))
                        .toList()));
        return tails;
    }

    @Override
    public List<OutboxEvent> findFailedEvents(int batchSize, int maxRetryCount) {
        if (batchSize <= 0) return List.of();
        try (ClientSession session = mongoClient.startSession()) {
            return session.withTransaction(() -> claimFailed(session, batchSize, maxRetryCount));
        } catch (RuntimeException e) {
            throw new OutboxPersistenceException("Failed to claim failed outbox events", e, isTransientConflict(e));
        }
    }

    // The due FAILED events, oldest createdAt first and one per aggregate, walked in chunks like the
    // PENDING claim. Only a lease in flight or (with dead-blocks-aggregate) a DEAD event holds a
    // retry back: a FAILED event already blocks the rest of its aggregate. The aggregates in flight
    // are bounded by the events in flight, few enough to collect at once; DEAD ones aren't, so they
    // are checked per chunk.
    private List<OutboxEvent> claimFailed(ClientSession session, int batchSize, int maxRetryCount) {
        Set<String> inFlight = collection().distinct(session, "aggregateId",
                        Filters.eq("status", OutboxEventStatus.PROCESSING.name()), String.class)
                .into(new HashSet<>());
        Bson due = Filters.and(
                Filters.eq("status", OutboxEventStatus.FAILED.name()),
                Filters.lt("retryCount", maxRetryCount),
                Filters.lte("nextRetryAt", new Date()),
                Filters.nin("aggregateId", inFlight));

        List<String> selected = new ArrayList<>();
        Set<String> seen = new HashSet<>();
        Document last = null;
        int chunk = 2 * batchSize;
        while (selected.size() < batchSize) {
            List<Document> rows = collection().find(session, after(due, last))
                    .projection(Projections.include("_id", "createdAt", "aggregateId"))
                    .sort(Sorts.ascending("createdAt", "_id"))
                    .limit(chunk)
                    .into(new ArrayList<>());
            if (rows.isEmpty()) break;
            last = rows.get(rows.size() - 1);

            List<Document> fresh = rows.stream().filter(row -> seen.add(row.getString("aggregateId"))).toList();
            Set<String> deadBlocked = config.ordering().deadBlocksAggregate() && !fresh.isEmpty()
                    ? blockedAmong(session, fresh.stream().map(row -> row.getString("aggregateId")).toList(),
                            List.of(OutboxEventStatus.DEAD.name()))
                    : Set.of();
            for (Document row : fresh) {
                if (!deadBlocked.contains(row.getString("aggregateId")) && selected.size() < batchSize) {
                    selected.add(row.getString("_id"));
                }
            }
            if (rows.size() < chunk) break;
            chunk = Math.min(2 * chunk, MAX_WALK_CHUNK);
        }
        return selected.isEmpty() ? List.of() : claim(session, selected);
    }

    // Those of aggregateIds that have an event in one of statuses.
    private Set<String> blockedAmong(ClientSession session, List<String> aggregateIds, List<String> statuses) {
        return collection().distinct(session, "aggregateId", Filters.and(
                        Filters.in("aggregateId", aggregateIds),
                        Filters.in("status", statuses)), String.class)
                .into(new HashSet<>());
    }

    // ids in claim order; the documents are read back only for these.
    private List<OutboxEvent> claim(ClientSession session, List<String> ids) {
        Date lockedUntil = Date.from(Instant.now().plus(mongoConfig.leaseDuration()));

        collection().updateMany(session,
                Filters.and(Filters.in("_id", ids),
                        Filters.in("status", OutboxEventStatus.PENDING.name(), OutboxEventStatus.FAILED.name())),
                Updates.combine(
                        Updates.set("status", OutboxEventStatus.PROCESSING.name()),
                        Updates.set("lockedBy", instanceId),
                        Updates.set("lockedUntil", lockedUntil)));

        Map<String, OutboxEvent> byId = new LinkedHashMap<>();
        collection().find(session, Filters.in("_id", ids))
                .forEach(doc -> byId.put(doc.getString("_id"), toEvent(doc)));
        return ids.stream().map(byId::get).toList();
    }

    // Only under this instance's lease: an outcome arriving after its lease was recovered is dropped,
    // and the event is published again. The lock fields stay set, which updateAll relies on to tell
    // the skipped events apart.
    @Override
    public void update(OutboxEvent event) {
        try {
            UpdateResult result = collection().updateOne(
                    Filters.and(Filters.eq("_id", event.getId()), Filters.eq("lockedBy", instanceId)),
                    updateFieldsFor(event));
            if (result.getMatchedCount() == 0) {
                warnUpdateSkipped(event);
            }
        } catch (RuntimeException e) {
            throw new OutboxPersistenceException("Failed to update outbox event: " + event.getId(), e);
        }
    }

    @Override
    public void updateAll(List<OutboxEvent> events) {
        if (events.isEmpty()) return;
        try {
            List<UpdateOneModel<Document>> models = events.stream()
                    .map(event -> new UpdateOneModel<Document>(
                            Filters.and(Filters.eq("_id", event.getId()), Filters.eq("lockedBy", instanceId)),
                            updateFieldsFor(event)))
                    .toList();
            var result = collection().bulkWrite(models);
            if (result.getMatchedCount() < events.size()) {
                // bulkWrite doesn't say which lease was reclaimed, so look for the exact ids.
                for (OutboxEvent event : events) {
                    if (collection().countDocuments(Filters.and(Filters.eq("_id", event.getId()),
                            Filters.eq("lockedBy", instanceId))) == 0) {
                        warnUpdateSkipped(event);
                    }
                }
            }
        } catch (RuntimeException e) {
            throw new OutboxPersistenceException("Failed to batch-update " + events.size() + " outbox event(s)", e);
        }
    }

    private void warnUpdateSkipped(OutboxEvent event) {
        log.warnf("Outbox event update skipped: lease no longer owned by this instance " +
                        "(id=%s, attemptedStatus=%s, instanceId=%s). The event was likely " +
                        "reclaimed by another instance after a stale-lock recovery.",
                event.getId(), event.getStatus(), instanceId);
    }

    private Bson updateFieldsFor(OutboxEvent event) {
        return Updates.combine(
                Updates.set("status", event.getStatus().name()),
                Updates.set("retryCount", event.getRetryCount()),
                Updates.set("lastError", event.getLastError()),
                Updates.set("publishedAt", toDate(event.getPublishedAt())),
                Updates.set("nextRetryAt", toDate(event.getNextRetryAt())));
    }

    @Override
    public int deletePublishedOlderThan(Duration olderThan, int batchSize) {
        return deleteBatch(OutboxEventStatus.PUBLISHED, "publishedAt", olderThan, batchSize);
    }

    @Override
    public int deleteDeadOlderThan(Duration olderThan, int batchSize) {
        return deleteBatch(OutboxEventStatus.DEAD, "createdAt", olderThan, batchSize);
    }

    private int deleteBatch(OutboxEventStatus status, String dateField, Duration olderThan, int batchSize) {
        try {
            Date cutoff = Date.from(Instant.now().minus(olderThan));
            Bson expired = Filters.and(Filters.eq("status", status.name()), Filters.lt(dateField, cutoff));
            List<String> ids = collection()
                    .find(expired)
                    .limit(batchSize)
                    .projection(Projections.include("_id"))
                    .map(doc -> doc.getString("_id"))
                    .into(new ArrayList<>());
            if (ids.isEmpty()) return 0;
            // Checked again: a DEAD event requeued in between is PENDING now and must stay.
            return (int) collection().deleteMany(Filters.and(Filters.in("_id", ids), expired)).getDeletedCount();
        } catch (RuntimeException e) {
            throw new OutboxPersistenceException("Failed to delete " + status + " outbox events", e);
        }
    }

    @Override
    public OutboxBacklogStats currentBacklogStats() {
        try {
            long pending = 0;
            long failed = 0;
            long dead = 0;
            Date oldestPendingCreatedAt = null;
            for (Document group : collection().aggregate(List.of(
                    Aggregates.match(Filters.in("status", OutboxEventStatus.PENDING.name(),
                            OutboxEventStatus.FAILED.name(), OutboxEventStatus.DEAD.name())),
                    Aggregates.group("$status", Accumulators.sum("count", 1L),
                            Accumulators.min("oldestCreatedAt", "$createdAt"))))) {
                long count = ((Number) group.get("count")).longValue();
                switch (OutboxEventStatus.valueOf(group.getString("_id"))) {
                    case PENDING -> {
                        pending = count;
                        oldestPendingCreatedAt = group.getDate("oldestCreatedAt");
                    }
                    case FAILED -> failed = count;
                    case DEAD -> dead = count;
                    default -> { }
                }
            }

            // PENDING events whose aggregate has a FAILED (or, with dead-blocks-aggregate, DEAD)
            // event, in one pass grouped by aggregate; on disk if a large backlog needs it.
            List<String> blocking = config.ordering().deadBlocksAggregate()
                    ? List.of(OutboxEventStatus.FAILED.name(), OutboxEventStatus.DEAD.name())
                    : List.of(OutboxEventStatus.FAILED.name());
            List<String> statuses = new ArrayList<>(blocking);
            statuses.add(OutboxEventStatus.PENDING.name());
            Document blocked = collection().aggregate(List.of(
                    Aggregates.match(Filters.in("status", statuses)),
                    Aggregates.group("$aggregateId",
                            Accumulators.sum("pending", new Document("$cond",
                                    List.of(new Document("$eq", List.of("$status", OutboxEventStatus.PENDING.name())), 1L, 0L))),
                            Accumulators.sum("blocking", new Document("$cond",
                                    List.of(new Document("$in", List.of("$status", blocking)), 1L, 0L)))),
                    Aggregates.match(Filters.and(Filters.gt("pending", 0), Filters.gt("blocking", 0))),
                    Aggregates.group(null, Accumulators.sum("aggregates", 1L), Accumulators.sum("pending", "$pending"))))
                    .allowDiskUse(true)
                    .first();
            long blockedAggregates = blocked != null ? ((Number) blocked.get("aggregates")).longValue() : 0;
            long blockedPending = blocked != null ? ((Number) blocked.get("pending")).longValue() : 0;

            long oldestPendingAgeSeconds = oldestPendingCreatedAt != null
                    ? Math.max(0, Duration.between(oldestPendingCreatedAt.toInstant(), Instant.now()).getSeconds())
                    : 0;
            return new OutboxBacklogStats(pending, failed, dead, oldestPendingAgeSeconds, blockedAggregates, blockedPending);
        } catch (RuntimeException e) {
            throw new OutboxPersistenceException("Failed to compute outbox backlog stats", e);
        }
    }

    @Override
    public long countByStatus(OutboxEventStatus status) {
        try {
            return collection().countDocuments(Filters.eq("status", status.name()));
        } catch (RuntimeException e) {
            throw new OutboxPersistenceException("Failed to count outbox events by status", e);
        }
    }

    @Override
    public List<OutboxEvent> findByStatus(OutboxEventStatus status, int offset, int limit) {
        if (limit < 1) {
            throw new IllegalArgumentException("limit must be at least 1, but was: " + limit);
        }
        // See OutboxAdministration.findByStatus; _id breaks ties for stable pages.
        Bson order = status == OutboxEventStatus.FAILED
                ? Sorts.ascending("nextRetryAt", "_id")
                : Sorts.ascending("createdAt", "_id");
        try {
            return collection().find(Filters.eq("status", status.name()))
                    .sort(order)
                    .skip(Math.max(0, offset))
                    .limit(limit)
                    .map(this::toEvent)
                    .into(new ArrayList<>());
        } catch (RuntimeException e) {
            throw new OutboxPersistenceException("Failed to load " + status + " outbox events", e);
        }
    }

    @Override
    public boolean requeueDeadEvent(String id) {
        try {
            UpdateResult result = collection().updateOne(
                    Filters.and(Filters.eq("_id", id), Filters.eq("status", OutboxEventStatus.DEAD.name())),
                    Updates.combine(
                            Updates.set("status", OutboxEventStatus.PENDING.name()),
                            Updates.set("retryCount", 0),
                            Updates.set("lastError", null),
                            Updates.set("nextRetryAt", null),
                            Updates.set("lockedBy", null),
                            Updates.set("lockedUntil", null)));
            return result.getModifiedCount() > 0;
        } catch (RuntimeException e) {
            throw new OutboxPersistenceException("Failed to requeue dead outbox event: " + id, e);
        }
    }

    @Override
    public long recoverStaleLocks() {
        long recovered = resetLeases(Filters.lt("lockedUntil", new Date()), "Failed to recover stale outbox locks");
        if (recovered > 0) {
            log.warnf("Recovered %s stale-locked outbox event(s) back to PENDING (instanceId=%s).",
                    recovered, instanceId);
        }
        return recovered;
    }

    @Override
    public long releaseStaleLocks() {
        long released = resetLeases(Filters.eq("lockedBy", instanceId), "Failed to release stale outbox locks");
        if (released > 0) {
            log.warnf("Released %s locked outbox event(s) back to PENDING (instanceId=%s).",
                    released, instanceId);
        }
        return released;
    }

    // Resets the PROCESSING events matching leaseFilter back to PENDING, without a lease.
    private long resetLeases(Bson leaseFilter, String errorMessage) {
        try {
            return collection().updateMany(
                    Filters.and(Filters.eq("status", OutboxEventStatus.PROCESSING.name()), leaseFilter),
                    Updates.combine(Updates.set("status", OutboxEventStatus.PENDING.name()),
                            Updates.set("lockedBy", null), Updates.set("lockedUntil", null)))
                    .getModifiedCount();
        } catch (RuntimeException e) {
            throw new OutboxPersistenceException(errorMessage, e);
        }
    }

    private Document toDocument(OutboxEvent event, long seq) {
        Document headers = new Document();
        event.getHeaders().forEach(headers::append);

        Document doc = new Document();
        doc.put("_id", event.getId());
        doc.put("eventType", event.getEventType());
        doc.put("aggregateType", event.getAggregateType());
        doc.put("aggregateId", event.getAggregateId());
        doc.put("payload", event.getPayload());
        doc.put("headers", headers);
        doc.put("status", event.getStatus().name());
        doc.put("retryCount", event.getRetryCount());
        doc.put("lastError", event.getLastError());
        doc.put("createdAt", toDate(event.getCreatedAt()));
        doc.put("publishedAt", toDate(event.getPublishedAt()));
        doc.put("nextRetryAt", toDate(event.getNextRetryAt()));
        doc.put("seq", seq);
        doc.put("lockedUntil", null);
        doc.put("lockedBy", null);
        return doc;
    }

    private OutboxEvent toEvent(Document doc) {
        Map<String, String> headers = new LinkedHashMap<>();
        Document headersDoc = doc.get("headers", Document.class);
        if (headersDoc != null) {
            headersDoc.forEach((k, v) -> headers.put(k, String.valueOf(v)));
        }
        return OutboxEvent.builder()
                .id(doc.getString("_id"))
                .eventType(doc.getString("eventType"))
                .aggregateType(doc.getString("aggregateType"))
                .aggregateId(doc.getString("aggregateId"))
                .payload(doc.getString("payload"))
                .headers(headers)
                .createdAt(toInstant(doc.getDate("createdAt")))
                .publishedAt(toInstant(doc.getDate("publishedAt")))
                .status(OutboxEventStatus.valueOf(doc.getString("status")))
                .retryCount(doc.getInteger("retryCount", 0))
                .lastError(doc.getString("lastError"))
                .nextRetryAt(toInstant(doc.getDate("nextRetryAt")))
                .build();
    }

    private static Date toDate(Instant instant) {
        return instant == null ? null : Date.from(instant);
    }

    private static Instant toInstant(Date date) {
        return date == null ? null : date.toInstant();
    }
}
