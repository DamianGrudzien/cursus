package io.github.damiangrudzien.outbox.mongodb;

import io.quarkus.test.common.QuarkusTestResourceLifecycleManager;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.utility.DockerImageName;

import java.util.HashMap;
import java.util.Map;

/**
 * {@code MongoDBContainer} auto-initializes itself as a single-node replica set, which is what
 * makes multi-document ACID transactions (required by {@code MongoOutboxRepository}'s claim
 * algorithm — see its class Javadoc) available at all; a plain standalone {@code mongod} does
 * not support transactions.
 */
public class QuarkusTestResMongo implements QuarkusTestResourceLifecycleManager {

    private MongoDBContainer mongoDBContainer;

    @Override
    public Map<String, String> start() {
        mongoDBContainer = new MongoDBContainer(DockerImageName.parse("mongo:7.0"));
        mongoDBContainer.start();
        Map<String, String> configs = new HashMap<>();
        configs.put("quarkus.mongodb.connection-string", mongoDBContainer.getConnectionString());
        return configs;
    }

    @Override
    public void stop() {
        if (mongoDBContainer != null) {
            mongoDBContainer.stop();
        }
    }
}
