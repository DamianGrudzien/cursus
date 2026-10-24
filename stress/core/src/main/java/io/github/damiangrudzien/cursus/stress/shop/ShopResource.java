package io.github.damiangrudzien.cursus.stress.shop;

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
    ShopStore shop;

    @POST
    @Path("/orders")
    public Shop.Order create(CreateOrder request) {
        return shop.createOrder(request.customerId(), request.amountCents(), false, false);
    }

    @POST
    @Path("/orders/{id}/pay")
    public Shop.Order pay(@PathParam("id") String id) {
        return shop.payOrder(id);
    }

    @POST
    @Path("/orders/{id}/ship")
    public Shop.Order ship(@PathParam("id") String id) {
        return shop.shipOrder(id);
    }

    @POST
    @Path("/inventory/{sku}/adjust")
    public Shop.StockItem adjust(@PathParam("sku") String sku, @QueryParam("delta") @DefaultValue("1") long delta) {
        return shop.adjustStock(sku, delta);
    }
}
