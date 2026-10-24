package io.github.damiangrudzien.cursus.stress.verify;

import io.github.damiangrudzien.cursus.core.model.OutboxEvent;
import io.github.damiangrudzien.cursus.core.model.OutboxEventStatus;
import io.github.damiangrudzien.cursus.core.spi.OutboxAdministration;
import io.github.damiangrudzien.cursus.stress.chaos.ChaosSettings;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;

import java.util.ArrayList;
import java.util.List;

/**
 * Plays the operator: "fixes" every DEAD event and puts it back through the library's own
 * {@link OutboxAdministration#requeueDeadEvent(String)}. With
 * {@code quarkus.cursus.ordering.dead-blocks-aggregate=true} the requeued event must be delivered
 * before the later events of its aggregate it was blocking, which the verifier checks.
 */
@ApplicationScoped
public class DeadEventRequeuer {

    public record Result(int dead, int requeued) {
    }

    private static final int PAGE_SIZE = 500;

    @Inject
    OutboxAdministration administration;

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
            // One atomic update of that event on every storage; it needs no surrounding transaction.
            if (administration.requeueDeadEvent(id)) {
                requeued++;
            }
        }
        return new Result(ids.size(), requeued);
    }

    // Through the library's own browse API, like an operator tool would: all ids first, since
    // requeuing while paging would shift the pages.
    private List<String> deadEventIds() {
        List<String> ids = new ArrayList<>();
        List<OutboxEvent> page;
        do {
            page = administration.findByStatus(OutboxEventStatus.DEAD, ids.size(), PAGE_SIZE);
            page.forEach(event -> ids.add(event.getId()));
        } while (page.size() == PAGE_SIZE);
        return ids;
    }
}
