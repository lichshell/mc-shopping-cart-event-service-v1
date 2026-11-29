package org.lich.shopping.cart.pub.event.v1.producer;

import java.util.concurrent.CompletableFuture;

import org.lich.shopping.cart.pub.event.v1.model.CartEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * Pattern (a) - real-time / event-driven: every event is handed to Kafka the moment it occurs
 * (the producer is configured with {@code linger.ms=0}). The caller gets a future per event.
 */
@Component
public class RealTimeCartProducer {

    private static final Logger log = LoggerFactory.getLogger(RealTimeCartProducer.class);

    private final CartEventSenders senders;
    private final TopicResolver topics;

    public RealTimeCartProducer(CartEventSenders senders, TopicResolver topics) {
        this.senders = senders;
        this.topics = topics;
    }

    public CompletableFuture<PublishResult> publish(CartEvent event, SerdeType serde) {
        String topic = topics.resolve(ProducerMode.REAL_TIME, serde);
        return senders.get(ProducerMode.REAL_TIME, serde)
                .send(topic, event)
                .thenApply(md -> new PublishResult(event.getEventId(), md.topic(), md.partition(), md.offset()))
                .whenComplete((result, error) -> {
                    if (error != null) {
                        log.warn("Real-time publish of event {} to {} failed: {}", event.getEventId(), topic, error.toString());
                    } else {
                        log.debug("Real-time published {} -> {}-{}@{}", event.getEventId(), result.topic(), result.partition(), result.offset());
                    }
                });
    }
}
