package org.lich.shopping.cart.pub.event.v1.producer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import org.lich.shopping.cart.pub.event.v1.model.CartEvent;
import org.lich.shopping.cart.pub.event.v1.model.CartEventType;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.confluent.kafka.schemaregistry.json.JsonSchemaProvider;
import io.confluent.kafka.schemaregistry.testutil.MockSchemaRegistry;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.confluent.kafka.schemaregistry.json.JsonSchema;
import io.confluent.kafka.serializers.json.KafkaJsonSchemaDeserializer;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.util.StreamUtils;

/**
 * Integration tests: real Spring context, real producers, in-JVM Kafka broker ({@code @EmbeddedKafka}) and the
 * Confluent in-memory registry ({@code mock://} URL). Events are read back with real consumers and
 * deserializers, so the serialization framing (schema id) and the schema enforcement are exercised end to end.
 * <p>
 * Runs with {@code mvn verify} (failsafe picks up {@code *IT}). Needs no Docker.
 */
@SpringBootTest(properties = {
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "app.kafka.schema-registry-url=mock://cart-it",
        "app.producers.micro-batch.flush-interval=200ms",
        "app.producers.micro-batch.max-batch-size=1000",
        "app.topics.partitions=2",
        "app.topics.replicas=1"
})
@EmbeddedKafka(partitions = 2, topics = {
        "cart-events-realtime-json", "cart-events-realtime-string",
        "cart-events-batch-json", "cart-events-batch-string",
        "cart-events-microbatch-json", "cart-events-microbatch-string"
})
class ProducerPatternsIT {

    private static final String SR_SCOPE = "cart-it";
    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Autowired EmbeddedKafkaBroker broker;
    @Autowired RealTimeCartProducer realTime;
    @Autowired BatchCartProducer batch;
    @Autowired MicroBatchCartProducer microBatch;

    @BeforeEach
    void registerSchemas() throws Exception {
        // The app runs with auto.register.schemas=false, exactly like against the real registry:
        // the subjects must exist first (docker: scripts/register-schemas.sh does this).
//        SchemaRegistryClient client = MockSchemaRegistry.getClientForScope(SR_SCOPE);
        SchemaRegistryClient client = MockSchemaRegistry.getClientForScope(SR_SCOPE, List.of(new JsonSchemaProvider()));
        String schemaText = StreamUtils.copyToString(
                getClass().getResourceAsStream("/schemas/cart-event.schema.json"), StandardCharsets.UTF_8);
        for (String subject : List.of("cart-events-realtime-json-value", "cart-events-batch-json-value", "cart-events-microbatch-json-value")) {
            client.register(subject, new JsonSchema(schemaText));
        }
    }

    // ------------------------------------------------------------------ (a) real-time

    @Test
    void realTime_jsonSchema_roundTripsThroughTheRegistry() throws Exception {
        CartEvent event = event("rt-j-" + id());

        PublishResult ack = realTime.publish(event, SerdeType.JSON_SCHEMA).get(10, TimeUnit.SECONDS);

        assertThat(ack.topic()).isEqualTo("cart-events-realtime-json");
        List<ConsumerRecord<String, CartEvent>> records = readJson("cart-events-realtime-json", event.getCartId(), 1);
        assertThat(records).hasSize(1);
        assertThat(records.get(0).key()).isEqualTo(event.getCartId());
        assertThat(records.get(0).value()).isEqualTo(event);
        assertThat(header(records.get(0), "event-id")).isEqualTo(event.getEventId());
    }

    @Test
    void realTime_jsonSchema_rejectsAnEventThatViolatesTheRegisteredSchema() {
        CartEvent invalid = event("rt-bad-" + id());
        invalid.setCurrency("euro"); // schema requires ^[A-Z]{3}$

        org.assertj.core.api.Assertions.assertThatThrownBy(
                        () -> realTime.publish(invalid, SerdeType.JSON_SCHEMA).get(10, TimeUnit.SECONDS))
                .satisfies(t -> assertThat(Failures.isSerializationFailure(t)).isTrue());

        assertThat(readJson("cart-events-realtime-json", invalid.getCartId(), 0)).isEmpty();
    }

    @Test
    void realTime_string_isPlainJsonText_withoutSchemaFraming() throws Exception {
        CartEvent event = event("rt-s-" + id());

        realTime.publish(event, SerdeType.STRING).get(10, TimeUnit.SECONDS);

        List<ConsumerRecord<String, String>> records = readString("cart-events-realtime-string", event.getCartId(), 1);
        assertThat(records).hasSize(1);
        assertThat(MAPPER.readValue(records.get(0).value(), CartEvent.class)).isEqualTo(event);
        assertThat(records.get(0).value()).startsWith("{"); // no magic byte / schema id prefix
    }

    @Test
    void realTime_eventsOfOneCartKeepTheirOrder() throws Exception {
        String cartId = "rt-order-" + id();
        for (CartEventType type : List.of(CartEventType.CART_CREATED, CartEventType.ITEM_ADDED, CartEventType.CART_CHECKED_OUT)) {
            CartEvent event = event(cartId);
            event.setEventType(type);
            realTime.publish(event, SerdeType.JSON_SCHEMA).get(10, TimeUnit.SECONDS);
        }

        List<ConsumerRecord<String, CartEvent>> records = readJson("cart-events-realtime-json", cartId, 3);

        assertThat(records).extracting(r -> r.value().getEventType())
                .containsExactly(CartEventType.CART_CREATED, CartEventType.ITEM_ADDED, CartEventType.CART_CHECKED_OUT);
        assertThat(records).extracting(ConsumerRecord::partition).containsOnly(records.get(0).partition());
    }

    // ------------------------------------------------------------------ (b) batch

    @Test
    void batch_jsonSchema_publishesEveryEvent() {
        String prefix = "b-j-" + id();
        List<CartEvent> events = events(prefix, 25);

        BatchPublishResult result = batch.publishBatch(events, SerdeType.JSON_SCHEMA);

        assertThat(result.succeeded()).isEqualTo(25);
        assertThat(result.failed()).isZero();
        List<ConsumerRecord<String, CartEvent>> records = readJson("cart-events-batch-json", prefix, 25);
        assertThat(records).extracting(r -> r.value().getEventId())
                .containsExactlyInAnyOrderElementsOf(events.stream().map(CartEvent::getEventId).toList());
    }

    @Test
    void batch_string_publishesEveryEvent() {
        String prefix = "b-s-" + id();

        BatchPublishResult result = batch.publishBatch(events(prefix, 10), SerdeType.STRING);

        assertThat(result.succeeded()).isEqualTo(10);
        assertThat(readString("cart-events-batch-string", prefix, 10)).hasSize(10);
    }

    @Test
    void batch_aSchemaViolationFailsOnlyThatEvent() {
        String prefix = "b-mix-" + id();
        List<CartEvent> events = new ArrayList<>(events(prefix, 4));
        events.get(2).setCurrency("nope");

        BatchPublishResult result = batch.publishBatch(events, SerdeType.JSON_SCHEMA);

        assertThat(result.requested()).isEqualTo(4);
        assertThat(result.succeeded()).isEqualTo(3);
        assertThat(result.failed()).isEqualTo(1);
        assertThat(result.failures().get(0).eventId()).isEqualTo(events.get(2).getEventId());
        assertThat(readJson("cart-events-batch-json", prefix, 3)).hasSize(3);
    }

    // ------------------------------------------------------------------ (c) micro-batch

    @Test
    void microBatch_jsonSchema_isPublishedByTheTimerWindow() {
        String prefix = "mb-j-" + id();
        List<CartEvent> events = events(prefix, 12);

        events.forEach(e -> assertThat(microBatch.submit(e, SerdeType.JSON_SCHEMA)).isTrue());

        // nobody calls flush(): the 200ms window does
        List<ConsumerRecord<String, CartEvent>> records = readJson("cart-events-microbatch-json", prefix, 12);
        assertThat(records).hasSize(12);
        assertThat(records).extracting(r -> r.value().getEventId())
                .containsExactlyInAnyOrderElementsOf(events.stream().map(CartEvent::getEventId).toList());
    }

    @Test
    void microBatch_string_isPublishedByTheTimerWindow() {
        String prefix = "mb-s-" + id();

        events(prefix, 6).forEach(e -> microBatch.submit(e, SerdeType.STRING));

        assertThat(readString("cart-events-microbatch-string", prefix, 6)).hasSize(6);
    }

    @Test
    void microBatch_bufferDrainsAndCountsDeliveries() {
        long before = microBatch.stats().delivered();
        events("mb-stats-" + id(), 5).forEach(e -> microBatch.submit(e, SerdeType.STRING));

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
            assertThat(microBatch.stats().queued()).isZero();
            assertThat(microBatch.stats().delivered()).isGreaterThanOrEqualTo(before + 5);
        });
    }

    // ------------------------------------------------------------------ helpers

    private static String id() {
        return UUID.randomUUID().toString().substring(0, 8);
    }

    private static CartEvent event(String cartId) {
        CartEvent event = TestFixtures.event(cartId);
        event.setEventId(UUID.randomUUID().toString());
        return event;
    }

    private static List<CartEvent> events(String cartPrefix, int count) {
        List<CartEvent> list = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            list.add(event(cartPrefix + "-" + i));
        }
        return list;
    }

    private static String header(ConsumerRecord<?, ?> record, String name) {
        return new String(record.headers().lastHeader(name).value(), StandardCharsets.UTF_8);
    }

    /** Reads JSON-Schema-encoded records whose key starts with {@code keyPrefix}; waits for {@code expected} (or 3s when 0). */
    private List<ConsumerRecord<String, CartEvent>> readJson(String topic, String keyPrefix, int expected) {
        Map<String, Object> props = consumerProps();
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, KafkaJsonSchemaDeserializer.class);
        props.put("schema.registry.url", "mock://" + SR_SCOPE);
        props.put("json.value.type", CartEvent.class.getName());
        try (Consumer<String, CartEvent> consumer = new KafkaConsumer<>(props)) {
            return collect(consumer, topic, keyPrefix, expected);
        }
    }

    private List<ConsumerRecord<String, String>> readString(String topic, String keyPrefix, int expected) {
        Map<String, Object> props = consumerProps();
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        try (Consumer<String, String> consumer = new KafkaConsumer<>(props)) {
            return collect(consumer, topic, keyPrefix, expected);
        }
    }

    private Map<String, Object> consumerProps() {
        Map<String, Object> props = new HashMap<>(KafkaTestUtils.consumerProps("it-" + id(), "true", broker));
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        return props;
    }

    private <V> List<ConsumerRecord<String, V>> collect(Consumer<String, V> consumer, String topic, String keyPrefix, int expected) {
        broker.consumeFromAnEmbeddedTopic(consumer, topic);
        List<ConsumerRecord<String, V>> matched = new ArrayList<>();
        long deadline = System.nanoTime() + Duration.ofSeconds(expected == 0 ? 3 : 20).toNanos();
        while (System.nanoTime() < deadline && (expected == 0 || matched.size() < expected)) {
            ConsumerRecords<String, V> polled = consumer.poll(Duration.ofMillis(250));
            for (ConsumerRecord<String, V> record : polled) {
                if (record.key() != null && record.key().startsWith(keyPrefix)) {
                    matched.add(record);
                }
            }
        }
        // per-partition order is preserved by the consumer; across partitions the test only compares per cart / as sets
        return matched;
    }
}
