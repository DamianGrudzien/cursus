package io.github.damiangrudzien.cursus.stress.mongodb;

import com.mongodb.ReadConcern;
import com.mongodb.TransactionOptions;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.Accumulators;
import com.mongodb.client.model.Aggregates;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.Projections;
import com.mongodb.client.model.Sorts;
import io.github.damiangrudzien.cursus.mongodb.OutboxMongodbConfig;
import io.github.damiangrudzien.cursus.stress.shop.Shop;
import io.github.damiangrudzien.cursus.stress.storage.StorageInspector;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.eclipse.microprofile.config.inject.ConfigProperty;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;

/** The report's view of MongoDB: the library's outbox collection and the shop's collections. */
@ApplicationScoped
public class MongoStorageInspector implements StorageInspector {

    private static final List<String> UNDELIVERED = List.of("PENDING", "PROCESSING", "FAILED");

    @Inject
    MongoClient mongoClient;

    @Inject
    OutboxMongodbConfig outboxConfig;

    @ConfigProperty(name = "quarkus.mongodb.database")
    String databaseName;

    private MongoDatabase db() {
        return mongoClient.getDatabase(databaseName);
    }

    private MongoCollection<Document> outbox() {
        return db().getCollection(outboxConfig.collectionName());
    }

    @Override
    public Backlog backlog() {
        try (ClientSession session = mongoClient.startSession()) {
            return backlog(session);
        }
    }

    @Override
    public Snapshot snapshot(Instant now) {
        // One snapshot-read-concern transaction for every number below (see StorageInspector.snapshot).
        try (ClientSession session = mongoClient.startSession()) {
            session.startTransaction(TransactionOptions.builder().readConcern(ReadConcern.SNAPSHOT).build());
            try {
                return snapshot(session, now);
            } finally {
                session.abortTransaction();
            }
        }
    }

    private Backlog backlog(ClientSession session) {
        Map<String, Long> byStatus = new LinkedHashMap<>();
        STATUSES.forEach(status -> byStatus.put(status, 0L));
        outbox().aggregate(session, List.of(Aggregates.group("$status", Accumulators.sum("n", 1L))))
                .forEach(group -> byStatus.put(group.getString("_id"), ((Number) group.get("n")).longValue()));
        Document oldest = outbox().find(session, Filters.in("status", UNDELIVERED))
                .sort(Sorts.ascending("createdAt"))
                .projection(Projections.include("createdAt"))
                .first();
        return new Backlog(byStatus, oldest == null ? null : oldest.getDate("createdAt").toInstant());
    }

    private Snapshot snapshot(ClientSession session, Instant now) {
        Backlog backlog = backlog(session);
        long publishedLastMinute = outbox().countDocuments(session, Filters.and(Filters.eq("status", "PUBLISHED"),
                Filters.gt("publishedAt", Date.from(now.minusSeconds(60)))));

        Document blocked = outbox().aggregate(session, List.of(
                        Aggregates.match(Filters.in("status", "PENDING", "FAILED", "DEAD")),
                        Aggregates.group(new Document("t", "$aggregateType").append("a", "$aggregateId"),
                                Accumulators.sum("dead", countIf(new Document("$eq", List.of("$status", "DEAD")))),
                                Accumulators.sum("waiting", countIf(new Document("$in", List.of("$status", List.of("PENDING", "FAILED")))))),
                        Aggregates.match(Filters.gt("dead", 0)),
                        Aggregates.group(null, Accumulators.sum("waiting", "$waiting"))))
                .first();
        long blockedBehindDead = blocked == null ? 0 : ((Number) blocked.get("waiting")).longValue();

        long orderMutations = sumEventSeq(session, MongoShopStore.ORDERS);
        long orderOutboxRows = outbox().countDocuments(session, Filters.eq("aggregateType", Shop.ORDER_AGGREGATE));
        long inventoryMutations = sumEventSeq(session, MongoShopStore.INVENTORY);
        long inventoryOutboxRows = outbox().countDocuments(session, Filters.eq("aggregateType", Shop.INVENTORY_AGGREGATE));

        List<String> mismatches = new ArrayList<>();
        if (orderMutations != orderOutboxRows) {
            mismatches.addAll(mismatches(session, MongoShopStore.ORDERS, Shop.ORDER_AGGREGATE));
        }
        if (inventoryMutations != inventoryOutboxRows) {
            mismatches.addAll(mismatches(session, MongoShopStore.INVENTORY, Shop.INVENTORY_AGGREGATE));
        }
        return new Snapshot(backlog, publishedLastMinute, blockedBehindDead, orderMutations, orderOutboxRows,
                inventoryMutations, inventoryOutboxRows, mismatches);
    }

    private static Document countIf(Document condition) {
        return new Document("$cond", List.of(condition, 1L, 0L));
    }

    private long sumEventSeq(ClientSession session, String collection) {
        Document sum = db().getCollection(collection)
                .aggregate(session, List.of(Aggregates.group(null, Accumulators.sum("total", "$eventSeq"))))
                .first();
        return sum == null ? 0 : ((Number) sum.get("total")).longValue();
    }

    /** Aggregates whose business-side eventSeq differs from their number of outbox events. */
    private List<String> mismatches(ClientSession session, String collection, String aggregateType) {
        Map<String, Long> eventSeq = new HashMap<>();
        db().getCollection(collection).find(session).projection(Projections.include("eventSeq"))
                .forEach(doc -> eventSeq.put(doc.getString("_id"), doc.getLong("eventSeq")));
        Map<String, List<String>> events = new HashMap<>();
        outbox().find(session, Filters.eq("aggregateType", aggregateType))
                .sort(Sorts.ascending("aggregateId", "seq"))
                .projection(Projections.include("aggregateId", "eventType", "status", "headers", "createdAt"))
                .forEach(doc -> {
                    Document headers = doc.get("headers", Document.class);
                    Object instance = headers == null ? null : headers.get("x-source-instance");
                    events.computeIfAbsent(doc.getString("aggregateId"), k -> new ArrayList<>())
                            .add(doc.getString("eventType") + "/" + doc.getString("status") + "@"
                                    + (instance == null ? "?" : instance) + " " + doc.getDate("createdAt").toInstant());
                });

        List<String> result = new ArrayList<>();
        Set<String> ids = new LinkedHashSet<>(eventSeq.keySet());
        ids.addAll(events.keySet());
        for (String id : ids) {
            Long seq = eventSeq.get(id);
            List<String> ofAggregate = events.getOrDefault(id, List.of());
            if (seq == null || seq != ofAggregate.size()) {
                result.add(aggregateType + " " + id + ": eventSeq=" + (seq == null ? "none" : seq)
                        + ", outbox rows=" + ofAggregate.size() + " [" + String.join(", ", ofAggregate) + "]");
                if (result.size() == 20) {
                    break;
                }
            }
        }
        return result;
    }

    @Override
    public void forEachOutboxEvent(Consumer<OutboxRow> action) {
        // _id is a string; MongoDB orders strings by their bytes - the binary order the merge needs.
        outbox().find()
                .projection(Projections.include("status", "publishedAt"))
                .sort(Sorts.ascending("_id"))
                .batchSize(5000)
                .forEach(doc -> {
                    Date publishedAt = doc.getDate("publishedAt");
                    action.accept(new OutboxRow(doc.getString("_id"), doc.getString("status"),
                            publishedAt == null ? null : publishedAt.toInstant()));
                });
    }

    @Override
    public void reset() {
        Bson all = new Document();
        outbox().deleteMany(all);
        db().getCollection(outboxConfig.collectionName() + "_counters").deleteMany(all);
        db().getCollection(MongoShopStore.ORDERS).deleteMany(all);
        db().getCollection(MongoShopStore.INVENTORY).deleteMany(all);
    }
}
