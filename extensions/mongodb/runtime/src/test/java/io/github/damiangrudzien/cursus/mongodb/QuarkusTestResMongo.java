package io.github.damiangrudzien.cursus.mongodb;

import io.quarkus.test.common.QuarkusTestResourceLifecycleManager;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.utility.DockerImageName;

import java.util.HashMap;
import java.util.Map;

/** {@code MongoDBContainer} starts a single-node replica set, which the claims' transactions need. */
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
