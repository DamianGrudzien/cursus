package io.github.quarkusoutbox.jdbc;

import io.github.quarkusoutbox.core.model.OutboxEvent;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.transaction.Transactional;

import java.util.List;

@ApplicationScoped
public class ClaimEventTestHelper {

    @Inject
    JdbcOutboxRepository jdbcOutboxRepository;

    @Transactional
    public List<String> getIdsInBatch(int batch) {
        return jdbcOutboxRepository.findPendingEvents(batch).stream().map(OutboxEvent::getId).toList();
    }

    @Transactional
    public List<String> getFailedIdsInBatch(int batch, int maxRetryCount) {
        return jdbcOutboxRepository.findFailedEvents(batch, maxRetryCount).stream().map(OutboxEvent::getId).toList();
    }
}
