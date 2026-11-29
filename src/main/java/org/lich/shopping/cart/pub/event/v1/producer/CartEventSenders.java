package org.lich.shopping.cart.pub.event.v1.producer;

import java.util.Map;

/** Lookup of the sender for a (mode, serde) pair. Closing it closes every underlying producer. */
public class CartEventSenders implements AutoCloseable {

    private final Map<ProducerMode, Map<SerdeType, CartEventSender>> senders;

    public CartEventSenders(Map<ProducerMode, Map<SerdeType, CartEventSender>> senders) {
        this.senders = senders;
    }

    public CartEventSender get(ProducerMode mode, SerdeType serde) {
        CartEventSender sender = senders.getOrDefault(mode, Map.of()).get(serde);
        if (sender == null) {
            throw new IllegalStateException("No sender configured for " + mode + " / " + serde);
        }
        return sender;
    }

    @Override
    public void close() {
        senders.values().forEach(bySerde -> bySerde.values().forEach(CartEventSender::close));
    }
}
