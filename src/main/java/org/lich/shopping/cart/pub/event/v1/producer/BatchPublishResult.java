package org.lich.shopping.cart.pub.event.v1.producer;

import java.util.List;

/** Outcome of publishing a batch: per-event failures are reported, they do not abort the rest of the batch. */
public record BatchPublishResult(String topic, int requested, int succeeded, int failed, List<Failure> failures) {

    public record Failure(String eventId, String error) {
    }
}
