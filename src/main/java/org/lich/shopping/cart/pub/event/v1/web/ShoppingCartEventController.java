package org.lich.shopping.cart.pub.event.v1.web;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.lich.shopping.cart.pub.event.v1.model.CartEvent;
import org.lich.shopping.cart.pub.event.v1.producer.BatchCartProducer;
import org.lich.shopping.cart.pub.event.v1.producer.BatchPublishResult;
import org.lich.shopping.cart.pub.event.v1.producer.Failures;
import org.lich.shopping.cart.pub.event.v1.producer.MicroBatchCartProducer;
import org.lich.shopping.cart.pub.event.v1.producer.ProducerMode;
import org.lich.shopping.cart.pub.event.v1.producer.PublishResult;
import org.lich.shopping.cart.pub.event.v1.producer.RealTimeCartProducer;
import org.lich.shopping.cart.pub.event.v1.producer.SerdeType;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

/**
 * Thin HTTP trigger for the three producer mode. {@code serde} selects the topic family:
 * {@code JSON_SCHEMA} (default) or {@code STRING}.
 */
@RestController
@RequestMapping("/api/carts/events")
public class ShoppingCartEventController {

    private static final long REAL_TIME_ACK_TIMEOUT_SECONDS = 30;
    private static final int MAX_SAMPLES = 5_000;

    private final RealTimeCartProducer realTime;
    private final BatchCartProducer batch;
    private final MicroBatchCartProducer microBatch;
    private final ShoppingCartEventFactory factory;

    public ShoppingCartEventController(RealTimeCartProducer realTime, BatchCartProducer batch,
                                       MicroBatchCartProducer microBatch, ShoppingCartEventFactory factory) {
        this.realTime = realTime;
        this.batch = batch;
        this.microBatch = microBatch;
        this.factory = factory;
    }

    /** (a) Publish one event now; responds once the broker has acknowledged it. */
    @PostMapping("/realtime")
    public PublishResult publishRealTime(@Valid @RequestBody CartEventRequest request,
                                         @RequestParam(defaultValue = "JSON_SCHEMA") SerdeType serde) {
        return await(realTime.publish(factory.from(request), serde));
    }

    /** (b) Publish a list together; responds with per-event outcome counts. */
    @PostMapping("/batch")
    public BatchPublishResult publishBatch(@Valid @RequestBody BatchCartEventRequest request,
                                           @RequestParam(defaultValue = "JSON_SCHEMA") SerdeType serde) {
        List<CartEvent> events = request.events().stream().map(factory::from).toList();
        return batch.publishBatch(events, serde);
    }

    /** (c) Buffer one event; it is published with the next micro-batch. 202 = accepted, not yet acknowledged. */
    @PostMapping("/micro-batch")
    public ResponseEntity<MicroBatchAccepted> publishMicroBatch(@Valid @RequestBody CartEventRequest request,
                                                                @RequestParam(defaultValue = "JSON_SCHEMA") SerdeType serde) {
        CartEvent event = factory.from(request);
        if (!microBatch.submit(event, serde)) {
            throw new ResponseStatusException(HttpStatus.TOO_MANY_REQUESTS, "Micro-batch buffer is full, retry later");
        }
        return ResponseEntity.accepted().body(new MicroBatchAccepted(event.getEventId(), microBatch.stats()));
    }

    /** Demo helper: generate {@code count} random valid events and push them through the chosen pattern. */
    @PostMapping("/samples")
    public Object publishSamples(@RequestParam ProducerMode pattern,
                                 @RequestParam(defaultValue = "10") int count,
                                 @RequestParam(defaultValue = "JSON_SCHEMA") SerdeType serde) {
        int n = Math.max(1, Math.min(count, MAX_SAMPLES));
        List<CartEvent> events = new ArrayList<>(n);
        for (int i = 0; i < n; i++) {
            events.add(factory.sample());
        }
        return switch (pattern) {
            case REAL_TIME -> {
                List<CompletableFuture<PublishResult>> futures = events.stream().map(e -> realTime.publish(e, serde)).toList();
                futures.forEach(this::await);
                yield Map.of("pattern", pattern, "serde", serde, "published", futures.size());
            }
            case BATCH -> batch.publishBatch(events, serde);
            case MICRO_BATCH -> {
                long accepted = events.stream().filter(e -> microBatch.submit(e, serde)).count();
                yield Map.of("pattern", pattern, "serde", serde, "accepted", accepted, "buffer", microBatch.stats());
            }
        };
    }

    private <T> T await(CompletableFuture<T> future) {
        try {
            return future.get(REAL_TIME_ACK_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Interrupted while waiting for Kafka", e);
        } catch (TimeoutException e) {
            throw new ResponseStatusException(HttpStatus.GATEWAY_TIMEOUT, "Kafka did not acknowledge in time", e);
        } catch (ExecutionException e) {
            if (Failures.isSerializationFailure(e)) {
                throw new ResponseStatusException(HttpStatus.UNPROCESSABLE_ENTITY,
                        "Event rejected by the serializer / registered schema: " + e.getCause().getMessage(), e.getCause());
            }
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE,
                    "Kafka publish failed: " + e.getCause().getMessage(), e.getCause());
        }
    }
}
