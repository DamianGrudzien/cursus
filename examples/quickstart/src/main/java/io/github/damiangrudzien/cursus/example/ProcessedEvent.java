package io.github.damiangrudzien.cursus.example;

import io.quarkus.hibernate.orm.panache.PanacheEntityBase;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;

import java.time.Instant;

/**
 * The consumer's deduplication table: Cursus delivers at least once, so the consumer records the
 * {@code outbox-event-id} of every event it handled, in the same transaction as its own work.
 */
@Entity
public class ProcessedEvent extends PanacheEntityBase {

    @Id
    public String eventId;

    public Instant processedAt;
}
