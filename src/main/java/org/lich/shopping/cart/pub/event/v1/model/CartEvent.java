package org.lich.shopping.cart.pub.event.v1.model;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * The message value. Its JSON shape is governed by {@code schemas/cart-event.schema.json}
 * (registered in Schema Registry as subject {@code <topic>-value}).
 * <p>
 * {@code occurredAt} is an ISO-8601 string on purpose: it keeps the wire format identical for the
 * JSON Schema serializer and for the plain String serializer.
 */
public class CartEvent {

    private String eventId;
    private CartEventType eventType;
    private String cartId;
    private String customerId;
    private List<CartItem> items = new ArrayList<>();
    private String currency;
    private BigDecimal totalAmount;
    private String occurredAt;

    public CartEvent() {
    }

    public CartEvent(String eventId, CartEventType eventType, String cartId, String customerId,
                     List<CartItem> items, String currency, BigDecimal totalAmount, String occurredAt) {
        this.eventId = eventId;
        this.eventType = eventType;
        this.cartId = cartId;
        this.customerId = customerId;
        this.items = items;
        this.currency = currency;
        this.totalAmount = totalAmount;
        this.occurredAt = occurredAt;
    }

    public String getEventId() {
        return eventId;
    }

    public void setEventId(String eventId) {
        this.eventId = eventId;
    }

    public CartEventType getEventType() {
        return eventType;
    }

    public void setEventType(CartEventType eventType) {
        this.eventType = eventType;
    }

    public String getCartId() {
        return cartId;
    }

    public void setCartId(String cartId) {
        this.cartId = cartId;
    }

    public String getCustomerId() {
        return customerId;
    }

    public void setCustomerId(String customerId) {
        this.customerId = customerId;
    }

    public List<CartItem> getItems() {
        return items;
    }

    public void setItems(List<CartItem> items) {
        this.items = items;
    }

    public String getCurrency() {
        return currency;
    }

    public void setCurrency(String currency) {
        this.currency = currency;
    }

    public BigDecimal getTotalAmount() {
        return totalAmount;
    }

    public void setTotalAmount(BigDecimal totalAmount) {
        this.totalAmount = totalAmount;
    }

    public String getOccurredAt() {
        return occurredAt;
    }

    public void setOccurredAt(String occurredAt) {
        this.occurredAt = occurredAt;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof CartEvent other)) {
            return false;
        }
        return Objects.equals(eventId, other.eventId)
                && eventType == other.eventType
                && Objects.equals(cartId, other.cartId)
                && Objects.equals(customerId, other.customerId)
                && Objects.equals(items, other.items)
                && Objects.equals(currency, other.currency)
                && CartItem.compare(totalAmount, other.totalAmount)
                && Objects.equals(occurredAt, other.occurredAt);
    }

    @Override
    public int hashCode() {
        return Objects.hash(eventId, eventType, cartId, customerId, items, currency,
                totalAmount == null ? null : totalAmount.stripTrailingZeros(), occurredAt);
    }

    @Override
    public String toString() {
        return "CartEvent{eventId='" + eventId + "', eventType=" + eventType + ", cartId='" + cartId
                + "', customerId='" + customerId + "', items=" + items + ", currency='" + currency
                + "', totalAmount=" + totalAmount + ", occurredAt='" + occurredAt + "'}";
    }
}
