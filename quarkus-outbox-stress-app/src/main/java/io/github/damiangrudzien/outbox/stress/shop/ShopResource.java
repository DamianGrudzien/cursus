package io.github.damiangrudzien.outbox.stress.shop;

import jakarta.inject.Inject;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.DefaultValue;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.QueryParam;
import jakarta.ws.rs.core.MediaType;

/**
 * Plain business API, so load can also be driven from outside (k6, hey, ...) through HTTP -
 * see {@code scripts/k6-orders.js}.
 */
@Path("/shop")
@Produces(MediaType.APPLICATION_JSON)
@Consumes(MediaType.APPLICATION_JSON)
public class ShopResource {

    public record CreateOrder(String customerId, long amountCents) {
    }

    @Inject
    OrderService orders;

    @Inject
    InventoryService inventory;

    @POST
    @Path("/orders")
    public ShopOrder create(CreateOrder request) {
        return orders.create(request.customerId(), request.amountCents(), false, false);
    }

    @POST
    @Path("/orders/{id}/pay")
    public ShopOrder pay(@PathParam("id") String id) {
        return orders.pay(id);
    }

    @POST
    @Path("/orders/{id}/ship")
    public ShopOrder ship(@PathParam("id") String id) {
        return orders.ship(id);
    }

    @POST
    @Path("/inventory/{sku}/adjust")
    public InventoryItem adjust(@PathParam("sku") String sku, @QueryParam("delta") @DefaultValue("1") long delta) {
        return inventory.adjust(sku, delta);
    }
}
