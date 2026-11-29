package org.lich.shopping.cart.pub.event.v1.web;

import java.math.BigDecimal;
import java.util.List;

import org.lich.shopping.cart.pub.event.v1.model.CartEventType;
import jakarta.validation.Valid;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;

/**
 * API input. {@code eventId}, {@code occurredAt} and {@code totalAmount} are not accepted from callers:
 * the service assigns them (see {@link ShoppingCartEventFactory}).
 */
public record CartEventRequest(
        @NotBlank String cartId,
        @NotBlank String customerId,
        @NotNull CartEventType eventType,
        @NotBlank @Pattern(regexp = "^[A-Z]{3}$", message = "must be a 3-letter upper-case ISO currency code") String currency,
        @NotNull @Valid List<ItemRequest> items) {

    public record ItemRequest(
            @NotBlank String sku,
            @NotBlank String name,
            @Min(1) int quantity,
            @NotNull @DecimalMin("0.0") BigDecimal unitPrice) {
    }
}
