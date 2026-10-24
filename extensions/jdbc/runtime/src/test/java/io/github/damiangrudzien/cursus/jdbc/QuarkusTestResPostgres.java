package io.github.damiangrudzien.cursus.jdbc;


import io.quarkus.test.common.QuarkusTestResourceLifecycleManager;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

import java.util.HashMap;
import java.util.Map;

public class QuarkusTestResPostgres implements QuarkusTestResourceLifecycleManager {

    private PostgreSQLContainer<?> postgreSQLContainer;
    @Override
    public Map<String, String> start() {
        postgreSQLContainer = new PostgreSQLContainer<>(DockerImageName.parse("postgres:16-alpine"));
        postgreSQLContainer.start();
        HashMap<String, String> configs = new HashMap<>();
        configs.putIfAbsent("quarkus.datasource.db-kind", "postgresql");
        configs.putIfAbsent("quarkus.datasource.jdbc.url", postgreSQLContainer.getJdbcUrl());
        configs.putIfAbsent("quarkus.datasource.username", postgreSQLContainer.getUsername());
        configs.putIfAbsent("quarkus.datasource.password", postgreSQLContainer.getPassword());
        return configs;
    }

    public void stop() {
        if (postgreSQLContainer != null) {
            postgreSQLContainer.stop();
        }
    }
}
