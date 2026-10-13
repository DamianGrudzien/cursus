package io.github.damiangrudzien.outbox.mongodb.deployment;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.damiangrudzien.outbox.core.model.OutboxEvent;
import io.github.damiangrudzien.outbox.core.spi.OutboxEventPublisher;
import io.quarkus.devui.tests.DevUIJsonRPCTest;
import io.quarkus.test.QuarkusDevModeTest;
import jakarta.enterprise.context.ApplicationScoped;
import org.jboss.shrinkwrap.api.asset.StringAsset;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The outbox Dev UI backend ({@code OutboxJsonRpcService}) on MongoDB storage, in a real dev-mode
 * application (MongoDB via Dev Services), called through Dev UI's own JSON-RPC channel. Same
 * checks as the JDBC module's {@code DevUiJsonRpcTest}, plus the backlog fallback: MongoDB storage
 * has no {@code OutboxStatsProvider}, so the counts come from {@code OutboxAdministration} and
 * the numbers only a stats provider computes are left out.
 */
public class DevUiJsonRpcTest extends DevUIJsonRPCTest {

    @RegisterExtension
    static final QuarkusDevModeTest test = new QuarkusDevModeTest()
            .withApplicationRoot(jar -> jar
                    .addClasses(StubPublisher.class)
                    .addAsResource(new StringAsset("""
                            quarkus.outbox.repository.type=mongodb
                            quarkus.outbox.enabled=false
                            """), "application.properties"));

    public DevUiJsonRpcTest() {
        super("quarkus-outbox-core");
    }

    @Test
    void backlogFallsBackToCountsWithoutAStatsProvider() throws Exception {
        JsonNode backlog = executeJsonRPCMethod("getBacklog");

        assertEquals(0, backlog.get("pending").asLong());
        assertEquals(0, backlog.get("failed").asLong());
        assertEquals(0, backlog.get("dead").asLong());
        for (String key : new String[]{"oldestPendingAgeSeconds", "blockedAggregates", "blockedPending"}) {
            // Dev UI's JSON-RPC drops null entries; the page shows a missing value as "n/a".
            assertFalse(backlog.hasNonNull(key), key + " should be missing or null in " + backlog);
        }
    }

    @Test
    void deadPageMethodsAnswerOnAnEmptyOutbox() throws Exception {
        assertEquals("0", executeJsonRPCMethod("getDeadCount").asText());

        JsonNode dead = executeJsonRPCMethod("getDeadEvents", Map.of("offset", 0, "limit", 10));
        assertTrue(dead.isArray());
        assertEquals(0, dead.size());

        assertFalse(executeJsonRPCMethod("requeueDeadEvent", Map.of("id", "no-such-event")).asBoolean());
    }

    @Test
    void failedPageMethodsAnswerOnAnEmptyOutbox() throws Exception {
        assertEquals("0", executeJsonRPCMethod("getFailedCount").asText());

        JsonNode failed = executeJsonRPCMethod("getFailedEvents", Map.of("offset", 0, "limit", 10));
        assertTrue(failed.isArray());
        assertEquals(0, failed.size());
    }

    /** No publisher module in this test; OutboxProcessor still needs a publisher bean. */
    @ApplicationScoped
    public static class StubPublisher implements OutboxEventPublisher {
        @Override
        public void publish(OutboxEvent event) {
        }
    }
}
