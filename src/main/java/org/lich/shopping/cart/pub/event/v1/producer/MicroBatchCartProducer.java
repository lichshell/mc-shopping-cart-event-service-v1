package org.lich.shopping.cart.pub.event.v1.producer;

import java.time.Duration;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import org.lich.shopping.cart.pub.event.v1.config.ProducerProperties;
import org.lich.shopping.cart.pub.event.v1.model.CartEvent;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * Pattern (c) - micro-batch production: callers {@link #submit} events one at a time into a bounded in-memory
 * buffer; a background thread publishes the buffer every {@code flush-interval}, or immediately once
 * {@code max-batch-size} events are waiting. Callers never block on Kafka, and Kafka sees small periodic bursts.
 * <p>
 * Trade-offs to be aware of: events in the buffer are lost if the JVM dies (use the real-time pattern, or an
 * outbox, when that is unacceptable); a full buffer rejects new events instead of growing without bound;
 * delivery failures are counted and logged, not retried beyond the producer's own retries.
 */
@Component
public class MicroBatchCartProducer {

    private static final Logger log = LoggerFactory.getLogger(MicroBatchCartProducer.class);

    private record Pending(CartEvent event, SerdeType serde) {
    }

    private final CartEventSenders senders;
    private final TopicResolver topics;
    private final Duration flushInterval;
    private final int maxBatchSize;
    private final BlockingQueue<Pending> queue;

    private final AtomicLong delivered = new AtomicLong();
    private final AtomicLong failed = new AtomicLong();
    private final AtomicLong rejected = new AtomicLong();

    private volatile ScheduledExecutorService scheduler;

    public MicroBatchCartProducer(CartEventSenders senders, TopicResolver topics, ProducerProperties props) {
        ProducerProperties.MicroBatch config = props.microBatch();
        this.senders = senders;
        this.topics = topics;
        this.flushInterval = config.flushInterval();
        this.maxBatchSize = Math.max(1, config.maxBatchSize());
        this.queue = new LinkedBlockingQueue<>(config.queueCapacity());
    }

    /** Starts the periodic flush. Kept separate from the constructor so unit tests can drive {@link #flush()} by hand. */
    @PostConstruct
    public void start() {
        ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "micro-batch-flusher");
            thread.setDaemon(true);
            return thread;
        });
        long periodMs = Math.max(1, flushInterval.toMillis());
        executor.scheduleWithFixedDelay(this::flushQuietly, periodMs, periodMs, TimeUnit.MILLISECONDS);
        this.scheduler = executor;
    }

    /** Stops the timer and publishes whatever is still buffered. Runs before the producers are closed. */
    @PreDestroy
    public void stop() {
        ScheduledExecutorService executor = scheduler;
        if (executor != null) {
            executor.shutdown();
            try {
                executor.awaitTermination(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        flushQuietly();
    }

    /** @return false when the buffer is full and the event was not accepted. */
    public boolean submit(CartEvent event, SerdeType serde) {
        if (!queue.offer(new Pending(event, serde))) {
            rejected.incrementAndGet();
            return false;
        }
        ScheduledExecutorService executor = scheduler;
        if (executor != null && queue.size() >= maxBatchSize) {
            executor.execute(this::flushQuietly); // size trigger: do not wait for the next tick
        }
        return true;
    }

    /**
     * Publishes everything currently buffered, in slices of at most {@code max-batch-size}.
     * Synchronized so a timer tick, a size trigger and the shutdown flush cannot interleave.
     *
     * @return number of events handed to Kafka by this call
     */
    public synchronized int flush() {
        int total = 0;
        List<Pending> slice = new ArrayList<>(maxBatchSize);
        while (queue.drainTo(slice, maxBatchSize) > 0) {
            total += slice.size();
            publish(slice);
            slice.clear();
        }
        return total;
    }

    public MicroBatchStats stats() {
        return new MicroBatchStats(queue.size(), delivered.get(), failed.get(), rejected.get());
    }

    private void publish(List<Pending> slice) {
        Map<SerdeType, List<CartEvent>> bySerde = new EnumMap<>(SerdeType.class);
        for (Pending pending : slice) {
            bySerde.computeIfAbsent(pending.serde(), key -> new ArrayList<>()).add(pending.event());
        }
        bySerde.forEach((serde, events) -> {
            String topic = topics.resolve(ProducerMode.MICRO_BATCH, serde);
            CartEventSender sender = senders.get(ProducerMode.MICRO_BATCH, serde);
            for (CartEvent event : events) {
                sender.send(topic, event).whenComplete((metadata, error) -> {
                    if (error == null) {
                        delivered.incrementAndGet();
                    } else {
                        failed.incrementAndGet();
                        log.error("Micro-batch delivery of event {} to {} failed: {}", event.getEventId(), topic, error.toString());
                    }
                });
            }
            sender.flush();
        });
        log.debug("Micro-batch flushed {} event(s)", slice.size());
    }

    private void flushQuietly() {
        try {
            flush();
        } catch (RuntimeException e) {
            // a scheduled task that throws is silently cancelled by the executor - keep the timer alive
            log.error("Micro-batch flush failed", e);
        }
    }
}
