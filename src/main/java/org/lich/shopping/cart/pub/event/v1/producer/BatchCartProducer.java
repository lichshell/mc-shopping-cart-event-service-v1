package org.lich.shopping.cart.pub.event.v1.producer;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.lich.shopping.cart.pub.event.v1.config.ProducerProperties;
import org.lich.shopping.cart.pub.event.v1.model.CartEvent;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * Pattern (b) - batch production: the caller collects many events and publishes them together.
 * <p>
 * The list is cut into chunks of {@code chunk-size}; each chunk is sent asynchronously (the Kafka producer
 * packs records into per-partition batches, see {@code batch.size}/{@code linger.ms}) and then flushed, so
 * memory use stays bounded. The call returns after every record is acknowledged, failed, or the overall
 * {@code send-timeout} elapsed. Individual failures are reported, not thrown.
 */
@Component
public class BatchCartProducer {

    private static final Logger log = LoggerFactory.getLogger(BatchCartProducer.class);

    private final CartEventSenders senders;
    private final TopicResolver topics;
    private final int chunkSize;
    private final Duration sendTimeout;

    public BatchCartProducer(CartEventSenders senders, TopicResolver topics, ProducerProperties props) {
        this.senders = senders;
        this.topics = topics;
        this.chunkSize = Math.max(1, props.batch().chunkSize());
        this.sendTimeout = props.batch().sendTimeout();
    }

    public BatchPublishResult publishBatch(List<CartEvent> events, SerdeType serde) {
        String topic = topics.resolve(ProducerMode.BATCH, serde);
        if (events.isEmpty()) {
            return new BatchPublishResult(topic, 0, 0, 0, List.of());
        }
        CartEventSender sender = senders.get(ProducerMode.BATCH, serde);

        List<CartEvent> sentEvents = new ArrayList<>(events.size());
        List<CompletableFuture<RecordMetadata>> futures = new ArrayList<>(events.size());
        for (int from = 0; from < events.size(); from += chunkSize) {
            for (CartEvent event : events.subList(from, Math.min(from + chunkSize, events.size()))) {
                sentEvents.add(event);
                futures.add(sender.send(topic, event));
            }
            sender.flush();
        }

        BatchPublishResult result = awaitAll(topic, sentEvents, futures);
        log.info("Batch to {}: requested={} succeeded={} failed={}", topic, result.requested(), result.succeeded(), result.failed());
        return result;
    }

    private BatchPublishResult awaitAll(String topic, List<CartEvent> events, List<CompletableFuture<RecordMetadata>> futures) {
        long deadline = System.nanoTime() + sendTimeout.toNanos();
        List<BatchPublishResult.Failure> failures = new ArrayList<>();
        int succeeded = 0;
        boolean interrupted = false;

        for (int i = 0; i < futures.size(); i++) {
            String eventId = events.get(i).getEventId();
            if (interrupted) {
                failures.add(new BatchPublishResult.Failure(eventId, "interrupted while waiting for acknowledgement"));
                continue;
            }
            try {
                futures.get(i).get(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
                succeeded++;
            } catch (ExecutionException e) {
                failures.add(new BatchPublishResult.Failure(eventId, String.valueOf(e.getCause())));
            } catch (TimeoutException e) {
                failures.add(new BatchPublishResult.Failure(eventId, "no acknowledgement within " + sendTimeout));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                interrupted = true;
                failures.add(new BatchPublishResult.Failure(eventId, "interrupted while waiting for acknowledgement"));
            }
        }
        return new BatchPublishResult(topic, events.size(), succeeded, failures.size(), List.copyOf(failures));
    }
}
