package org.lich.shopping.cart.pub.event.v1.producer;

import org.apache.kafka.common.errors.SerializationException;

public final class Failures {

    private Failures() {
    }

    /**
     * True when a serializer rejected the event (for the JSON Schema serde: the event violates the
     * registered schema). Walks the cause chain because Spring Kafka and CompletableFuture wrap errors.
     */
    public static boolean isSerializationFailure(Throwable throwable) {
        for (Throwable t = throwable; t != null; t = t.getCause()) {
            if (t instanceof SerializationException) {
                return true;
            }
            if (t.getCause() == t) {
                break;
            }
        }
        return false;
    }
}
