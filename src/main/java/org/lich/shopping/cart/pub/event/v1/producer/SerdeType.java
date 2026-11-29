package org.lich.shopping.cart.pub.event.v1.producer;

/** How the message value is serialized. */
public enum SerdeType {
    /** Confluent {@code KafkaJsonSchemaSerializer}: schema-id framed, validated against the registered schema. */
    JSON_SCHEMA,
    /** {@code StringSerializer} carrying the same JSON text: no framing, no schema enforcement. */
    STRING
}
