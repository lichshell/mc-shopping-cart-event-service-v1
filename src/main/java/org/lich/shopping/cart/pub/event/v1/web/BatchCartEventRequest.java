package org.lich.shopping.cart.pub.event.v1.web;

import java.util.List;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotEmpty;

public record BatchCartEventRequest(@NotEmpty @Valid List<CartEventRequest> events) {
}
