package org.lich.shopping.cart.pub.event.v1.producer;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;

import org.lich.shopping.cart.pub.event.v1.model.CartEvent;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;

/** In-memory {@link CartEventSender}: records what was sent and can simulate failures or missing acks. */
class FakeCartEventSender implements CartEventSender {

    record Sent(String topic, CartEvent event) {
    }

    final List<Sent> sent = new CopyOnWriteArrayList<>();
    private final AtomicInteger flushes = new AtomicInteger();

    /** Events matching this predicate fail with a RuntimeException. */
    volatile Predicate<CartEvent> failWhen = event -> false;
    /** When true, send() returns a future that never completes (broker never acknowledges). */
    volatile boolean neverAcknowledge;

    @Override
    public CompletableFuture<RecordMetadata> send(String topic, CartEvent event) {
        sent.add(new Sent(topic, event));
        if (neverAcknowledge) {
            return new CompletableFuture<>();
        }
        if (failWhen.test(event)) {
            return CompletableFuture.failedFuture(new RuntimeException("simulated failure for " + event.getEventId()));
        }
        long offset = sent.size() - 1L;
        return CompletableFuture.completedFuture(new RecordMetadata(new TopicPartition(topic, 0), offset, 0, 0L, 0, 0));
    }

    @Override
    public void flush() {
        flushes.incrementAndGet();
    }

    int flushCount() {
        return flushes.get();
    }

    List<String> topics() {
        return sent.stream().map(Sent::topic).distinct().toList();
    }

    List<CartEvent> events() {
        return sent.stream().map(Sent::event).toList();
    }
}
