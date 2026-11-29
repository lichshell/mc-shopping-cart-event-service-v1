package org.lich.shopping.cart.pub.event.v1.config;

import java.time.Clock;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.Map;
import java.util.function.Function;

import org.lich.shopping.cart.pub.event.v1.model.CartEvent;
import org.lich.shopping.cart.pub.event.v1.producer.CartEventSender;
import org.lich.shopping.cart.pub.event.v1.producer.CartEventSenders;
import org.lich.shopping.cart.pub.event.v1.producer.KafkaCartEventSender;
import org.lich.shopping.cart.pub.event.v1.producer.ProducerMode;
import org.lich.shopping.cart.pub.event.v1.producer.SerdeType;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.confluent.kafka.serializers.json.KafkaJsonSchemaSerializer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;

/**
 * Builds one producer per (pattern, serde). Patterns get their own producers so that each can be tuned
 * independently (linger, batch size, compression) without affecting the others.
 */
@Configuration
public class KafkaProducerConfig {

    // Confluent serializer settings (string literals = the documented config keys)
    private static final String SCHEMA_REGISTRY_URL = "schema.registry.url";
    private static final String AUTO_REGISTER_SCHEMAS = "auto.register.schemas";
    private static final String USE_LATEST_VERSION = "use.latest.version";
    private static final String LATEST_COMPATIBILITY_STRICT = "latest.compatibility.strict";
    private static final String JSON_FAIL_INVALID_SCHEMA = "json.fail.invalid.schema";

    @Bean
    Clock clock() {
        return Clock.systemUTC();
    }
    @Bean
    CartEventSenders cartEventSenders(
            @Value("${spring.kafka.bootstrap-servers}") String bootstrapServers,
            @Value("${app.kafka.schema-registry-url}") String schemaRegistryUrl,
            ProducerProperties props,
            ObjectMapper objectMapper) {

        Map<ProducerMode, Map<SerdeType, CartEventSender>> senders = new EnumMap<>(ProducerMode.class);

        senders.put(ProducerMode.REAL_TIME, pair("real-time", bootstrapServers, schemaRegistryUrl, objectMapper,
                props.realTime().lingerMs(), props.realTime().batchSizeBytes(), props.realTime().compression()));
        senders.put(ProducerMode.BATCH, pair("batch", bootstrapServers, schemaRegistryUrl, objectMapper,
                props.batch().lingerMs(), props.batch().batchSizeBytes(), props.batch().compression()));
        senders.put(ProducerMode.MICRO_BATCH, pair("micro-batch", bootstrapServers, schemaRegistryUrl, objectMapper,
                props.microBatch().lingerMs(), props.microBatch().batchSizeBytes(), props.microBatch().compression()));

        return new CartEventSenders(senders);
    }

    private static Map<SerdeType, CartEventSender> pair(String pattern, String bootstrapServers, String schemaRegistryUrl,
                                                       ObjectMapper objectMapper, int lingerMs, int batchSizeBytes,
                                                       String compression) {
        // --- JSON Schema serde: value is the CartEvent POJO, validated against the registered schema ---
        Map<String, Object> jsonConfig = baseConfig(pattern + "-json", bootstrapServers, lingerMs, batchSizeBytes, compression);
        jsonConfig.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaJsonSchemaSerializer.class);
        jsonConfig.put(SCHEMA_REGISTRY_URL, schemaRegistryUrl);
        // Do not let the app invent schemas: use what is registered under <topic>-value ...
        jsonConfig.put(AUTO_REGISTER_SCHEMAS, false);
        jsonConfig.put(USE_LATEST_VERSION, true);
        // ... the registered schema is hand-written, not derived from the POJO, so skip the derived-vs-latest compat check
        jsonConfig.put(LATEST_COMPATIBILITY_STRICT, false);
        // ... and reject any event that does not validate against it
        jsonConfig.put(JSON_FAIL_INVALID_SCHEMA, true);
        KafkaTemplate<String, CartEvent> jsonTemplate =
                new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(jsonConfig));

        // --- String serde: value is the same JSON rendered by Jackson; nothing enforces the schema ---
        Map<String, Object> stringConfig = baseConfig(pattern + "-string", bootstrapServers, lingerMs, batchSizeBytes, compression);
        stringConfig.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        KafkaTemplate<String, String> stringTemplate =
                new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(stringConfig));

        Map<SerdeType, CartEventSender> bySerde = new EnumMap<>(SerdeType.class);
        bySerde.put(SerdeType.JSON_SCHEMA, new KafkaCartEventSender<>(jsonTemplate, Function.<CartEvent>identity()));
        bySerde.put(SerdeType.STRING, new KafkaCartEventSender<>(stringTemplate, event -> toJson(objectMapper, event)));
        return bySerde;
    }

    private static Map<String, Object> baseConfig(String clientId, String bootstrapServers, int lingerMs,
                                                  int batchSizeBytes, String compression) {
        Map<String, Object> config = new HashMap<>();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        config.put(ProducerConfig.CLIENT_ID_CONFIG, "cart-producer-" + clientId);
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        // Durability: no acknowledged event is lost, retries cannot create duplicates or reorder within a partition
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        // Pattern-specific throughput tuning
        config.put(ProducerConfig.LINGER_MS_CONFIG, lingerMs);
        config.put(ProducerConfig.BATCH_SIZE_CONFIG, batchSizeBytes);
        config.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, compression);
        return config;
    }

    private static String toJson(ObjectMapper objectMapper, CartEvent event) {
        try {
            return objectMapper.writeValueAsString(event);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Cannot render CartEvent " + event.getEventId() + " as JSON", e);
        }
    }
}
