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
 * MongoDB-based implementation of {@link OutboxRepository}, targeting a MongoDB replica set
 * (required for the multi-document transactions this repository's claim algorithm relies on —
 * a standalone {@code mongod} does not support transactions at all; even a single-node replica
 * set does). Also implements the optional {@link StaleLockRecoverable} and {@link
 * StaleLockRelease} SPIs, mirroring {@code JdbcOutboxRepository}'s lease-based locking,
 * {@link OutboxStatsProvider} (the {@code cursus.backlog.*} gauges) and
 * {@link OutboxAdministration} (count, browse and requeue for operators and the Dev UI).
 * <p>
 * MongoDB has no JTA/XA participation, so unlike {@code JdbcOutboxRepository}, {@link #save}
 * cannot give {@code OutboxService.publish()}'s {@code @Transactional(MANDATORY)} ambient-
 * transaction trick any real atomicity — it throws {@link UnsupportedOperationException} rather
 * than silently persisting an event with no actual guarantee. The real entry point for this
 * storage backend is {@code MongoOutboxService.publish(event, ClientSession)}, used inside the
 * caller's own {@code session.startTransaction()} alongside their business write — which only
 * gives a real atomicity guarantee when that business write is also against this same MongoDB
 * deployment, in the same session.
 *
 * <h2>Per-aggregate ordering without {@code SELECT ... FOR UPDATE SKIP LOCKED}</h2>
 * MongoDB has no cross-document {@code NOT EXISTS}/row locking equivalent, so the anti-join that
 * guarantees "at most one claimable event per {@code aggregateId} across the cluster" ({@link
 * OutboxRepository}'s class Javadoc) is done as one multi-document read-then-write inside the
 * library's own internal {@code ClientSession} transaction (separate from, and unrelated to, the
 * caller's own session for {@code save}): walk the {@code PENDING} events oldest
 * {@code createdAt} first, skip aggregates that are blocked (an event {@code PROCESSING}, or
 * {@code FAILED}/{@code DEAD} per {@code quarkus.cursus.ordering.dead-blocks-aggregate}), take
 * the earliest-by-{@code seq} event(s) of each remaining aggregate, then mark them
 * {@code PROCESSING} — all within one transaction, so no other instance can observe or act on a
 * partial result. Two instances claiming the same event both write it, so one of them gets a
 * {@code WriteConflict} and {@code withTransaction} retries its whole claim.
 *
 * <h2>{@code seq}: one counter per aggregate</h2>
 * An aggregate's order is {@code seq}, allocated by {@code saveWithSession} from a counter
 * document per {@code aggregateId} (collection {@code <collection-name>_counters}), incremented
 * inside the caller's transaction. Two transactions publishing for the same aggregate both write
 * that counter, so the second gets a {@code WriteConflict} and — retried by
 * {@code ClientSession.withTransaction} — allocates its number only after the first committed:
 * an aggregate's {@code seq} order is its commit order, with no gaps from rolled-back
 * transactions. Transactions of different aggregates never touch the same counter. ({@code seq}
 * is not comparable across aggregates; which aggregates a claim serves first goes by
 * {@code createdAt}, as in {@code JdbcOutboxRepository}.)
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

    // A claim's walk over the PENDING events reads chunks growing from twice the batch up to this,
    // so passing a long run of events that yield nothing (a hot or blocked aggregate's) takes few
    // round trips; it also bounds the $in lists built from a chunk.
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

    // quarkus.cursus.mongodb.client. Looked up, not injected, so the deployment step registers the
    // client (MongoClientBuildItem) to have its bean created and kept.
    private static String clientName(OutboxMongodbBuildTimeConfig buildTimeConfig) {
        return buildTimeConfig.client().orElse(DEFAULT_CLIENT_NAME);
    }

    // The client's database, read by its (public) property name rather than through the Mongo
    // extension's own config classes, which aren't API. A named client's key may be written with
    // or without quotes around the name, and the lookup doesn't treat the two as the same key.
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
     * Creates the outbox collection and its indexes if missing. Called at {@code RUNTIME_INIT} by
     * {@code MongoOutboxRecorder}, mirroring {@code JdbcOutboxRecorder}'s table creation, when
     * {@code quarkus.cursus.mongodb.auto-create-collection=true}.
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
        // The claim's walk over PENDING events (covered: no document fetch), status pages,
        // DEAD cleanup.
        coll.createIndex(Indexes.ascending("status", "createdAt", "_id", "aggregateId"));
        // Per aggregate: is it blocked, its first PENDING event, a chain's next ones.
        coll.createIndex(Indexes.ascending("aggregateId", "status", "seq"));
        coll.createIndex(Indexes.ascending("status", "nextRetryAt"));
        coll.createIndex(Indexes.ascending("status", "publishedAt"));
        log.infof("Outbox MongoDB collection initialized (instanceId=%s).", instanceId);
    }

    // Instances starting together (several replicas of a first deployment) can all see the
    // collection missing: the ones losing the race get NamespaceExists, which is what they wanted.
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
     * Mongo-specific publish affordance (not part of {@link OutboxRepository}), used by
     * {@code MongoOutboxService.publish(event, session)}. Allocates {@code seq} from the event's
     * aggregate counter and inserts, both within the caller's own session/transaction.
     * <p>
     * A {@link MongoException} labelled {@code TransientTransactionError} (e.g. the
     * {@code WriteConflict} of two transactions publishing for the same aggregate) is rethrown
     * as it is, not wrapped: {@code ClientSession.withTransaction} retries the whole transaction
     * only for such an exception.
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

    // Per aggregate, not one global counter: a single counter document serialized every
    // publishing transaction of the whole deployment (each conflicting with every concurrent one).
    // See the class Javadoc for what the per-aggregate counter guarantees.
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
            throw new OutboxPersistenceException("Failed to claim pending outbox events", e);
        }
    }

    private List<OutboxEvent> claimPending(ClientSession session, int batchSize, int maxEventsPerAggregate) {
        List<String> blockingStatuses = config.ordering().deadBlocksAggregate()
                ? List.of(OutboxEventStatus.PROCESSING.name(), OutboxEventStatus.FAILED.name(), OutboxEventStatus.DEAD.name())
                : List.of(OutboxEventStatus.PROCESSING.name(), OutboxEventStatus.FAILED.name());
        List<ChainHead> heads = findHeads(session, batchSize, blockingStatuses);
        if (heads.isEmpty()) {
            return List.of();
        }

        // Same selection as JdbcOutboxRepository.findPendingEvents(int, int): heads first, so a
        // few hot aggregates can't crowd out cold ones; then each head's following events, in head
        // order, while capacity remains. Always a prefix of an aggregate's events.
        int capacity = batchSize - heads.size();
        Map<String, List<String>> tails = capacity > 0 && maxEventsPerAggregate > 1
                ? findTails(session, heads, maxEventsPerAggregate - 1)
                : Map.of();
        List<String> selected = new ArrayList<>();
        for (ChainHead head : heads) {
            selected.add(head.id());
            List<String> tail = tails.getOrDefault(head.id(), List.of());
            List<String> taken = tail.subList(0, Math.min(tail.size(), capacity));
            selected.addAll(taken);
            capacity -= taken.size();
        }
        return claim(session, selected);
    }

    private record ChainHead(String id, long seq) {
    }

    // The heads of up to batchSize claimable aggregates, oldest createdAt first. The PENDING
    // events are walked in (createdAt, _id) order, in chunks, over the covering
    // (status, createdAt, _id, aggregateId) index; only an aggregate seen for the first time costs
    // anything more, and that is decided per chunk with two queries bounded by the chunk: which
    // of its new aggregates are blocked, and the first PENDING event (by seq) of the others - one
    // DISTINCT_SCAN step of the (aggregateId, status, seq) index per aggregate.
    //
    // So a claim costs about the batch, not the backlog. The aggregation this replaced grouped
    // every PENDING event by aggregate: 555 ms at 300k PENDING (40 ms now), 2.2 s with 300k FAILED
    // aggregates (0.6 s now) - and it excluded blocked aggregates with a distinct() of all of them
    // passed to $nin, which fails outright ("distinct too big, 16mb cap") with about 400k of
    // them, the size of the backlog a long broker outage leaves behind. The walk still passes
    // every PENDING event in front of the claimable ones - a hot aggregate's or blocked
    // aggregates' - but at the cost of reading index keys (~3-4 us each), not of queries.
    private List<ChainHead> findHeads(ClientSession session, int batchSize, List<String> blockingStatuses) {
        List<ChainHead> heads = new ArrayList<>();
        Set<String> seen = new HashSet<>();
        Document last = null;
        int chunk = 2 * batchSize;
        while (heads.size() < batchSize) {
            Bson pending = Filters.eq("status", OutboxEventStatus.PENDING.name());
            Bson filter = last == null ? pending : Filters.and(pending, Filters.or(
                    Filters.gt("createdAt", last.getDate("createdAt")),
                    Filters.and(Filters.eq("createdAt", last.getDate("createdAt")),
                            Filters.gt("_id", last.getString("_id")))));
            List<Document> rows = collection().find(session, filter)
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
                          int batchSize, List<ChainHead> heads) {
        Set<String> blocked = collection().distinct(session, "aggregateId", Filters.and(
                        Filters.in("aggregateId", aggregateIds),
                        Filters.in("status", blockingStatuses)), String.class)
                .into(new HashSet<>());
        List<String> open = aggregateIds.stream().filter(id -> !blocked.contains(id)).toList();
        if (open.isEmpty()) return;

        Map<String, ChainHead> byAggregate = new HashMap<>();
        collection().aggregate(session, List.of(
                        Aggregates.match(Filters.and(
                                Filters.eq("status", OutboxEventStatus.PENDING.name()),
                                Filters.in("aggregateId", open))),
                        Aggregates.sort(Sorts.ascending("aggregateId", "seq")),
                        Aggregates.group("$aggregateId",
                                Accumulators.first("headId", "$_id"),
                                Accumulators.first("headSeq", "$seq"))))
                .forEach(group -> byAggregate.put(group.getString("_id"),
                        new ChainHead(group.getString("headId"), group.getLong("headSeq"))));
        for (String aggregateId : open) {
            ChainHead head = byAggregate.get(aggregateId);
            if (head != null && heads.size() < batchSize) {
                heads.add(head);
            }
        }
    }

    // Per head, the ids of up to limit PENDING events of its aggregate after it, in seq order:
    // one (aggregateId, status, seq) index range per head, however long the aggregate's backlog.
    private Map<String, List<String>> findTails(ClientSession session, List<ChainHead> heads, int limit) {
        Map<String, List<String>> tails = new HashMap<>();
        collection().aggregate(session, List.of(
                        Aggregates.match(Filters.in("_id", heads.stream().map(ChainHead::id).toList())),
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
            throw new OutboxPersistenceException("Failed to claim failed outbox events", e);
        }
    }

    private List<OutboxEvent> claimFailed(ClientSession session, int batchSize, int maxRetryCount) {
        // Only exclude aggregates with something else PROCESSING right now - a FAILED event's own
        // aggregate naturally has this one FAILED row (that's what's being claimed), and the
        // claim invariant guarantees no other non-terminal row can exist for it at the same time
        // (see the claim algorithm in the class Javadoc).
        // Bounded by the events in flight (about a batch per instance, plus a crashed instance's
        // until their leases are recovered), unlike the FAILED and DEAD aggregates, which a PENDING
        // claim therefore checks per walked chunk instead (findHeads).
        Set<String> blocked = blockedAggregateIds(session, Set.of(OutboxEventStatus.PROCESSING.name()));

        List<Document> selected = collection()
                .find(session, Filters.and(
                        Filters.eq("status", OutboxEventStatus.FAILED.name()),
                        Filters.lt("retryCount", maxRetryCount),
                        Filters.lte("nextRetryAt", new Date()),
                        Filters.nin("aggregateId", blocked)))
                .sort(Sorts.ascending("createdAt", "_id"))
                .limit(batchSize)
                .projection(Projections.include("_id"))
                .into(new ArrayList<>());
        if (selected.isEmpty()) {
            return List.of();
        }

        return claim(session, selected.stream().map(doc -> doc.getString("_id")).toList());
    }

    private Set<String> blockedAggregateIds(ClientSession session, Set<String> statuses) {
        return collection().distinct(session, "aggregateId", Filters.in("status", statuses), String.class)
                .into(new HashSet<>());
    }

    // ids in claim order; the full documents are read back (inside the same transaction, so with
    // the PROCESSING status just set) only for these.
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
                // At least one event's lease was reclaimed since claiming; bulkWrite doesn't say
                // which, so fall back to the per-event path's own warning for an exact id.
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
            List<String> ids = collection()
                    .find(Filters.and(Filters.eq("status", status.name()), Filters.lt(dateField, cutoff)))
                    .limit(batchSize)
                    .projection(Projections.include("_id"))
                    .map(doc -> doc.getString("_id"))
                    .into(new ArrayList<>());
            if (ids.isEmpty()) return 0;
            return (int) collection().deleteMany(Filters.in("_id", ids)).getDeletedCount();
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

            // Same definition as JdbcOutboxRepository: PENDING events whose aggregate has a FAILED
            // (or, with dead-blocks-aggregate, DEAD) event. One pass grouped by aggregate, over the
            // (aggregateId, status) index, instead of one lookup per PENDING event.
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
        // Same order as JdbcOutboxRepository.findByStatus (see OutboxAdministration), served by the
        // (status, nextRetryAt) and (status, createdAt) indexes; _id breaks ties for stable pages.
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
