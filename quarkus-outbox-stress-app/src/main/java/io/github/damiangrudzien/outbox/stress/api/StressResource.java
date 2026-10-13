package io.github.damiangrudzien.outbox.stress.api;

import io.agroal.api.AgroalDataSource;
import io.github.damiangrudzien.outbox.stress.chaos.ChaosSettings;
import io.github.damiangrudzien.outbox.stress.load.LoadGenerator;
import io.github.damiangrudzien.outbox.stress.load.LoadProfile;
import io.github.damiangrudzien.outbox.stress.verify.DeadEventRequeuer;
import io.github.damiangrudzien.outbox.stress.verify.ReportService;
import io.github.damiangrudzien.outbox.stress.verify.StressReport;
import io.quarkus.runtime.Quarkus;
import jakarta.inject.Inject;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.DELETE;
import jakarta.ws.rs.DefaultValue;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.PUT;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.QueryParam;
import jakarta.ws.rs.WebApplicationException;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;

/**
 * Control plane for stress runs: start/stop load, set chaos, read the verdict.
 */
@Path("/stress")
@Produces(MediaType.APPLICATION_JSON)
@Consumes(MediaType.APPLICATION_JSON)
public class StressResource {

    @Inject
    LoadGenerator loadGenerator;

    @Inject
    ChaosSettings chaos;

    @Inject
    ReportService reports;

    @Inject
    AgroalDataSource dataSource;

    @Inject
    DeadEventRequeuer requeuer;

    @POST
    @Path("/load")
    public LoadGenerator.Status startLoad(LoadProfile profile) {
        try {
            return loadGenerator.start(profile == null ? new LoadProfile(null, null, null, null, null, null, null) : profile);
        } catch (IllegalStateException e) {
            throw new WebApplicationException(e.getMessage(), Response.Status.CONFLICT);
        }
    }

    @GET
    @Path("/load")
    public LoadGenerator.Status loadStatus() {
        return loadGenerator.status();
    }

    @DELETE
    @Path("/load")
    public LoadGenerator.Status stopLoad() {
        return loadGenerator.stop();
    }

    @GET
    @Path("/chaos")
    public ChaosSettings.Settings getChaos() {
        return chaos.get();
    }

    @PUT
    @Path("/chaos")
    public ChaosSettings.Settings setChaos(ChaosSettings.Settings settings) {
        try {
            chaos.set(settings);
        } catch (IllegalArgumentException e) {
            throw new WebApplicationException(e.getMessage(), Response.Status.BAD_REQUEST);
        }
        return chaos.get();
    }

    @GET
    @Path("/report")
    public StressReport report() {
        return reports.report();
    }

    /**
     * Marks every DEAD event as fixed (poison events are let through on this replica from now on)
     * and, unless {@code requeue=false}, requeues it through the library's
     * {@code OutboxAdministration.requeueDeadEvent}.
     */
    @POST
    @Path("/dead/requeue")
    @Consumes(MediaType.WILDCARD)
    public DeadEventRequeuer.Result requeueDead(@QueryParam("requeue") @DefaultValue("true") boolean requeue) {
        return requeuer.requeueAll(requeue);
    }

    /**
     * Kills this replica on the spot, like SIGKILL / OOM-kill / pulled power: no shutdown hooks,
     * so its outbox leases are NOT released and must expire before another replica recovers
     * them. An endpoint rather than {@code docker kill}, so crash scenarios work the same on
     * any container runtime.
     */
    @POST
    @Path("/crash")
    @Consumes(MediaType.WILDCARD)
    public Response crash() {
        new Thread(() -> {
            sleepQuietly(200);
            Runtime.getRuntime().halt(137);
        }, "stress-crash").start();
        return Response.accepted().build();
    }

    /**
     * Graceful shutdown, like SIGTERM from an orchestrator: the outbox releases this replica's
     * leases immediately so the others can take over without waiting for them to expire.
     */
    @POST
    @Path("/shutdown")
    @Consumes(MediaType.WILDCARD)
    public Response shutdown() {
        new Thread(() -> {
            sleepQuietly(200);
            Quarkus.asyncExit(0);
        }, "stress-shutdown").start();
        return Response.accepted().build();
    }

    private static void sleepQuietly(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Wipes all business, outbox and verifier data. Only meant for an idle cluster between runs;
     * Kafka topics are left as they are (the verifier has already committed past them).
     */
    @POST
    @Path("/reset")
    @Consumes(MediaType.WILDCARD)
    public Response reset() throws SQLException {
        if (loadGenerator.status().running()) {
            throw new WebApplicationException("Stop the load run first", Response.Status.CONFLICT);
        }
        try (Connection connection = dataSource.getConnection(); Statement statement = connection.createStatement()) {
            statement.execute("""
                    TRUNCATE outbox_events, shop_order, inventory_item, verifier_delivery, verifier_event,
                             verifier_aggregate_progress, verifier_ordering_violation, dead_letter
                    """);
        }
        return Response.noContent().build();
    }
}
