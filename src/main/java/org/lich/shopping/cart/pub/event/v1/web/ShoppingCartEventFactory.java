package org.lich.shopping.cart.pub.event.v1.web;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

import org.lich.shopping.cart.pub.event.v1.model.CartEvent;
import org.lich.shopping.cart.pub.event.v1.model.CartEventType;
import org.lich.shopping.cart.pub.event.v1.model.CartItem;
import org.springframework.stereotype.Component;

/** Turns API input (or random samples) into schema-conformant {@link CartEvent}s. */
@Component
public class ShoppingCartEventFactory {

    private static final List<CartItem> CATALOG = List.of(
            new CartItem("SKU-1001", "Coffee beans 1kg", 1, new BigDecimal("12.50")),
            new CartItem("SKU-1002", "Pour-over kettle", 1, new BigDecimal("39.90")),
            new CartItem("SKU-1003", "Paper filters (100)", 1, new BigDecimal("4.20")),
            new CartItem("SKU-1004", "Ceramic mug", 1, new BigDecimal("8.00")));

    private final Clock clock;

    public ShoppingCartEventFactory(Clock clock) {
        this.clock = clock;
    }

    public CartEvent from(CartEventRequest request) {
        List<CartItem> items = request.items().stream()
                .map(i -> new CartItem(i.sku(), i.name(), i.quantity(), i.unitPrice()))
                .toList();
        return build(request.eventType(), request.cartId(), request.customerId(), request.currency(), items);
    }

    /** A random but valid event, for demos and smoke tests. */
    public CartEvent sample() {
        ThreadLocalRandom random = ThreadLocalRandom.current();
        CartItem template = CATALOG.get(random.nextInt(CATALOG.size()));
        CartItem item = new CartItem(template.getSku(), template.getName(), 1 + random.nextInt(3), template.getUnitPrice());
        CartEventType type = CartEventType.values()[random.nextInt(CartEventType.values().length)];
        return build(type, "cart-" + random.nextInt(1000), "cust-" + random.nextInt(100), "EUR", List.of(item));
    }

    private CartEvent build(CartEventType type, String cartId, String customerId, String currency, List<CartItem> items) {
        BigDecimal total = items.stream()
                .map(i -> i.getUnitPrice().multiply(BigDecimal.valueOf(i.getQuantity())))
                .reduce(BigDecimal.ZERO, BigDecimal::add);
        return new CartEvent(UUID.randomUUID().toString(), type, cartId, customerId, items, currency, total,
                Instant.now(clock).toString());
    }
}
