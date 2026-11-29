package org.lich.shopping.cart.pub.event.v1.producer;

/** Broker acknowledgement for a single published event. */
public record PublishResult(String eventId, String topic, int partition, long offset) {
}
