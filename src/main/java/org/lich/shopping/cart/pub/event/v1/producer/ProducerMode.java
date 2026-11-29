package org.lich.shopping.cart.pub.event.v1.producer;

public enum ProducerMode {
    /** Publish individual events as they occur. */
    REAL_TIME,
    /** Collect multiple records and publish them together. */
    BATCH,
    /** Collect records over a short time window and publish periodically. */
    MICRO_BATCH
}
