package org.lich.shopping.cart.pub.event.v1.producer;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.lich.shopping.cart.pub.event.v1.config.AppTopicsProperties;
import org.lich.shopping.cart.pub.event.v1.config.ProducerProperties;
import org.lich.shopping.cart.pub.event.v1.model.CartEvent;
import org.lich.shopping.cart.pub.event.v1.model.CartEventType;
import org.lich.shopping.cart.pub.event.v1.model.CartItem;

/** Shared builders for unit and integration tests. */
final class TestFixtures {

    static final String RT_JSON = "rt-json";
    static final String RT_STRING = "rt-string";
    static final String B_JSON = "b-json";
    static final String B_STRING = "b-string";
    static final String MB_JSON = "mb-json";
    static final String MB_STRING = "mb-string";

    private TestFixtures() {
    }

    static AppTopicsProperties topics() {
        return new AppTopicsProperties(RT_JSON, RT_STRING, B_JSON, B_STRING, MB_JSON, MB_STRING, 3, (short) 1, false);
    }

    static TopicResolver resolver() {
        return new TopicResolver(topics());
    }

    static ProducerProperties producerProps(int batchChunkSize, Duration batchSendTimeout,
                                            Duration flushInterval, int maxBatchSize, int queueCapacity) {
        return new ProducerProperties(
                new ProducerProperties.RealTime(0, 16_384, "none"),
                new ProducerProperties.Batch(batchChunkSize, 0, 16_384, "none", batchSendTimeout),
                new ProducerProperties.MicroBatch(flushInterval, maxBatchSize, queueCapacity, 0, 16_384, "none"));
    }

    static CartEventSenders senders(ProducerMode pattern, CartEventSender json, CartEventSender string) {
        return new CartEventSenders(Map.of(pattern, Map.of(SerdeType.JSON_SCHEMA, json, SerdeType.STRING, string)));
    }

    static CartEvent event(String cartId) {
        return new CartEvent(
                UUID.randomUUID().toString(),
                CartEventType.ITEM_ADDED,
                cartId,
                "cust-1",
                List.of(new CartItem("SKU-1", "Coffee beans 1kg", 2, new BigDecimal("12.50"))),
                "EUR",
                new BigDecimal("25.00"),
                "2026-11-25T09:00:00Z");
    }

    static List<CartEvent> events(String cartPrefix, int count) {
        return java.util.stream.IntStream.range(0, count).mapToObj(i -> event(cartPrefix + "-" + i)).toList();
    }
}
