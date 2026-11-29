package org.lich.shopping.cart.pub.event.v1.web;

import org.lich.shopping.cart.pub.event.v1.producer.MicroBatchStats;

/** 202 body for the micro-batch endpoint: the event is buffered, not yet acknowledged by Kafka. */
public record MicroBatchAccepted(String eventId, MicroBatchStats buffer) {
}
