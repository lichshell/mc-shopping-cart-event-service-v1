package org.lich.shopping.cart.pub.event.v1.producer;

import java.util.concurrent.CompletableFuture;

import org.lich.shopping.cart.pub.event.v1.model.CartEvent;
import org.apache.kafka.clients.producer.RecordMetadata;

/**
 * Sends one {@link CartEvent} to a topic with a particular value serde. The three producer patterns are
 * built on top of this abstraction, which also keeps them unit-testable without a Kafka client.
 */
public interface CartEventSender {

    /** Never throws for send problems (including serialization): failures complete the returned future. */
    CompletableFuture<RecordMetadata> send(String topic, CartEvent event);

    /** Blocks until every record handed to {@link #send} so far has been transmitted. */
    void flush();

    default void close() {
    }
}
