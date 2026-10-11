package io.github.damiangrudzien.outbox.stress.verify;

import io.agroal.api.AgroalDataSource;
import io.github.damiangrudzien.outbox.jdbc.JdbcOutboxRepository;
import io.github.damiangrudzien.outbox.stress.chaos.ChaosSettings;
import io.quarkus.narayana.jta.QuarkusTransaction;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;

/**
 * Plays the operator: "fixes" every DEAD event and puts it back through the library's own
 * {@link JdbcOutboxRepository#requeueDeadEvent(String)}. With
 * {@code quarkus.outbox.ordering.dead-blocks-aggregate=true} the requeued event must be delivered
 * before the later events of its aggregate it was blocking, which the verifier checks.
 */
@ApplicationScoped
public class DeadEventRequeuer {

    public record Result(int dead, int requeued) {
    }

    @Inject
    AgroalDataSource dataSource;

    @Inject
    JdbcOutboxRepository repository;

    @Inject
    ChaosSettings chaos;

    /**
     * @param requeue {@code false} only cures the DEAD events on this replica. In a cluster,
     *                cure on every replica first, then requeue on one - otherwise a replica
     *                that still treats the event as poison just sends it back to DEAD.
     */
    public Result requeueAll(boolean requeue) {
        List<String> ids = deadEventIds();
        chaos.cure(ids);
        if (!requeue) {
            return new Result(ids.size(), 0);
        }
        int requeued = 0;
        for (String id : ids) {
            if (QuarkusTransaction.requiringNew().call(() -> repository.requeueDeadEvent(id))) {
                requeued++;
            }
        }
        return new Result(ids.size(), requeued);
    }

    private List<String> deadEventIds() {
        List<String> ids = new ArrayList<>();
        try (Connection c = dataSource.getConnection();
             Statement s = c.createStatement();
             ResultSet rs = s.executeQuery("SELECT id FROM outbox_events WHERE status = 'DEAD'")) {
            while (rs.next()) {
                ids.add(rs.getString(1));
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot list DEAD events", e);
        }
        return ids;
    }
}
