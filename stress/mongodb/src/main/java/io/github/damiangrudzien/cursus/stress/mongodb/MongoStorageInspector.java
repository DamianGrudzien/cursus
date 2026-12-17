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
import io.github.damiangrudzien.cursus.stress.shop.StressEvents;
import io.github.damiangrudzien.cursus.stress.storage.StorageInspector;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.eclipse.microprofile.config.inject.ConfigProperty;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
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

        List<String> mismatches = new ArrayList<>(mismatches(session, MongoShopStore.ORDERS, Shop.ORDER_AGGREGATE,
                orderMutations != orderOutboxRows));
        mismatches.addAll(mismatches(session, MongoShopStore.INVENTORY, Shop.INVENTORY_AGGREGATE,
                inventoryMutations != inventoryOutboxRows));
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

    /**
     * Up to 20 aggregates whose business-side eventSeq differs from their number of outbox events,
     * with those events. Every aggregate with outbox events is compared on each report; a business
     * document without any (eventSeq above 0, no event) is looked for only when the totals differ,
     * since otherwise the per-aggregate check above already accounts for every event.
     */
    private List<String> mismatches(ClientSession session, String collection, String aggregateType,
                                    boolean totalsDiffer) {
        Map<String, String> summaries = new LinkedHashMap<>();
        outbox().aggregate(session, List.of(
                        Aggregates.match(Filters.eq("aggregateType", aggregateType)),
                        Aggregates.group("$aggregateId", Accumulators.sum("n", 1L)),
                        Aggregates.lookup(collection, "_id", "_id", "business"),
                        Aggregates.project(new Document("n", 1)
                                .append("eventSeq", new Document("$first", "$business.eventSeq"))),
                        Aggregates.match(Filters.expr(new Document("$ne", List.of("$eventSeq", "$n")))),
                        Aggregates.limit(20)))
                .forEach(doc -> summaries.put(doc.getString("_id"), "eventSeq="
                        + (doc.get("eventSeq") == null ? "none" : doc.get("eventSeq"))
                        + ", outbox rows=" + ((Number) doc.get("n")).longValue()));
        if (totalsDiffer && summaries.size() < 20) {
            db().getCollection(collection).aggregate(session, List.of(
                            Aggregates.match(Filters.gt("eventSeq", 0L)),
                            Aggregates.lookup(outboxConfig.collectionName(), "_id", "aggregateId", "events"),
                            Aggregates.match(Filters.expr(new Document("$eq", List.of(new Document("$size",
                                    new Document("$filter", new Document("input", "$events")
                                            .append("cond", new Document("$eq", List.of("$$this.aggregateType", aggregateType))))),
                                    0)))),
                            Aggregates.project(Projections.include("eventSeq")),
                            Aggregates.limit(20 - summaries.size())))
                    .forEach(doc -> summaries.put(doc.getString("_id"),
                            "eventSeq=" + doc.get("eventSeq") + ", outbox rows=0"));
        }

        List<String> result = new ArrayList<>();
        summaries.forEach((id, summary) -> {
            List<String> events = new ArrayList<>();
            outbox().find(session, Filters.and(Filters.eq("aggregateType", aggregateType), Filters.eq("aggregateId", id)))
                    .sort(Sorts.ascending("seq"))
                    .projection(Projections.include("eventType", "status", "headers", "createdAt"))
                    .forEach(doc -> {
                        Document headers = doc.get("headers", Document.class);
                        Object instance = headers == null ? null : headers.get(StressEvents.HEADER_SOURCE_INSTANCE);
                        events.add(doc.getString("eventType") + "/" + doc.getString("status") + "@"
                                + (instance == null ? "?" : instance) + " " + doc.getDate("createdAt").toInstant());
                    });
            result.add(aggregateType + " " + id + ": " + summary + " [" + String.join(", ", events) + "]");
        });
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
