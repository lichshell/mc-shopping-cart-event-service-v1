package org.lich.shopping.cart.pub.event.v1.config;

import java.time.Duration;

import org.springframework.boot.context.properties.ConfigurationProperties;

/** Per-pattern producer tuning. See application.yml for the defaults and the meaning of each pattern. */
@ConfigurationProperties(prefix = "app.producers")
public record ProducerProperties(RealTime realTime, Batch batch, MicroBatch microBatch) {

    /** (a) Real-time: every event is sent as soon as it occurs. */
    public record RealTime(int lingerMs, int batchSizeBytes, String compression) {
    }

    /** (b) Batch: the caller supplies a list; it is sent in chunks, flushed and awaited. */
    public record Batch(int chunkSize, int lingerMs, int batchSizeBytes, String compression, Duration sendTimeout) {
    }

    /** (c) Micro-batch: events are buffered and flushed every {@code flushInterval} or at {@code maxBatchSize}. */
    public record MicroBatch(Duration flushInterval, int maxBatchSize, int queueCapacity,
                             int lingerMs, int batchSizeBytes, String compression) {
    }
}
