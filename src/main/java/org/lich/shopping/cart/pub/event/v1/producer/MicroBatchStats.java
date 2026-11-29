package org.lich.shopping.cart.pub.event.v1.producer;

/**
 * Snapshot of the micro-batch buffer.
 *
 * @param queued    events waiting for the next flush
 * @param delivered events acknowledged by the broker
 * @param failed    events whose delivery failed (serialization or broker error)
 * @param rejected  events refused because the buffer was full
 */
public record MicroBatchStats(int queued, long delivered, long failed, long rejected) {
}
