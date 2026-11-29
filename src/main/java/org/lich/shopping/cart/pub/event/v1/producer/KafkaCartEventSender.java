package org.lich.shopping.cart.pub.event.v1.producer;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;

import org.lich.shopping.cart.pub.event.v1.model.CartEvent;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

/**
 * {@link CartEventSender} backed by a {@link KafkaTemplate}. The value type {@code V} is what the
 * configured Kafka serializer expects: {@link CartEvent} for the JSON Schema serializer, or a
 * pre-rendered JSON {@code String} for the String serializer.
 * <p>
 * The record key is the {@code cartId}, so all events of one cart land on one partition, in order.
 */
public class KafkaCartEventSender<V> implements CartEventSender {

    static final String HEADER_EVENT_ID = "event-id";
    static final String HEADER_EVENT_TYPE = "event-type";

    private final KafkaTemplate<String, V> template;
    private final Function<CartEvent, V> valueMapper;

    public KafkaCartEventSender(KafkaTemplate<String, V> template, Function<CartEvent, V> valueMapper) {
        this.template = template;
        this.valueMapper = valueMapper;
    }

    @Override
    public CompletableFuture<RecordMetadata> send(String topic, CartEvent event) {
        try {
            ProducerRecord<String, V> record = new ProducerRecord<>(
                    topic, null, null, event.getCartId(), valueMapper.apply(event), headersFor(event));
            return template.send(record).thenApply(SendResult::getRecordMetadata);
        } catch (RuntimeException e) {
            // KafkaProducer.send() throws SerializationException synchronously; normalise to a failed future
            return CompletableFuture.failedFuture(e);
        }
    }

    @Override
    public void flush() {
        template.flush();
    }

    @Override
    public void close() {
        template.destroy();
        if (template.getProducerFactory() instanceof DefaultKafkaProducerFactory<?, ?> factory) {
            factory.destroy();
        }
    }

    private static List<Header> headersFor(CartEvent event) {
        return List.of(
                new RecordHeader(HEADER_EVENT_ID, bytes(event.getEventId())),
                new RecordHeader(HEADER_EVENT_TYPE, bytes(String.valueOf(event.getEventType()))));
    }

    private static byte[] bytes(String value) {
        return value == null ? null : value.getBytes(StandardCharsets.UTF_8);
    }
}
