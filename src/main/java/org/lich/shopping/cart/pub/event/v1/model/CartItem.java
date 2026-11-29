package org.lich.shopping.cart.pub.event.v1.model;

import java.math.BigDecimal;
import java.util.Objects;

/** A cart line. Plain POJO (not a record) so Jackson and the JSON Schema serializer treat it predictably. */
public class CartItem {

    private String sku;
    private String name;
    private int quantity;
    private BigDecimal unitPrice;

    public CartItem() {
    }

    public CartItem(String sku, String name, int quantity, BigDecimal unitPrice) {
        this.sku = sku;
        this.name = name;
        this.quantity = quantity;
        this.unitPrice = unitPrice;
    }

    public String getSku() {
        return sku;
    }

    public void setSku(String sku) {
        this.sku = sku;
    }

    public String getName() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
    }

    public int getQuantity() {
        return quantity;
    }

    public void setQuantity(int quantity) {
        this.quantity = quantity;
    }

    public BigDecimal getUnitPrice() {
        return unitPrice;
    }

    public void setUnitPrice(BigDecimal unitPrice) {
        this.unitPrice = unitPrice;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof CartItem other)) {
            return false;
        }
        return quantity == other.quantity
                && Objects.equals(sku, other.sku)
                && Objects.equals(name, other.name)
                && compare(unitPrice, other.unitPrice);
    }

    @Override
    public int hashCode() {
        return Objects.hash(sku, name, quantity, unitPrice == null ? null : unitPrice.stripTrailingZeros());
    }

    @Override
    public String toString() {
        return "CartItem{sku='" + sku + "', name='" + name + "', quantity=" + quantity + ", unitPrice=" + unitPrice + '}';
    }

    /** 9.90 and 9.9 are the same price after a JSON round trip. */
    static boolean compare(BigDecimal a, BigDecimal b) {
        return a == null ? b == null : b != null && a.compareTo(b) == 0;
    }
}
