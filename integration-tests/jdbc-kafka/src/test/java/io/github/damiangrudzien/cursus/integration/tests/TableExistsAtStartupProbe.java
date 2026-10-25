package io.github.damiangrudzien.cursus.integration.tests;

import io.agroal.api.AgroalDataSource;
import io.quarkus.runtime.StartupEvent;
import jakarta.annotation.Priority;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.inject.Inject;
import jakarta.interceptor.Interceptor;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;

/**
 * Observes {@code StartupEvent} at the same priority Quarkus Scheduler uses to start firing
 * {@code @Scheduled} jobs ({@code Interceptor.Priority.PLATFORM_BEFORE} — the lowest available,
 * chosen specifically so jobs start before regular observers). If the outbox table is not
 * already there by the time an observer at this exact priority tier runs, no
 * {@code @Scheduled} job could safely run yet either — this is the precise boundary condition
 * that used to race (see {@code JdbcOutboxRecorder}).
 */
@ApplicationScoped
public class TableExistsAtStartupProbe {

    @Inject
    AgroalDataSource dataSource;

    private volatile boolean tableExisted;
    private volatile SQLException failure;

    void probe(@Observes @Priority(Interceptor.Priority.PLATFORM_BEFORE) StartupEvent event) {
        try (Connection conn = dataSource.getConnection();
             ResultSet rs = conn.getMetaData().getTables(null, null, "outbox_events", null)) {
            tableExisted = rs.next();
        } catch (SQLException e) {
            failure = e;
        }
    }

    public boolean tableExisted() {
        return tableExisted;
    }

    public SQLException getFailure() {
        return failure;
    }
}
