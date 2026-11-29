package org.lich.shopping.cart.pub.event.v1.producer;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.List;

import org.lich.shopping.cart.pub.event.v1.model.CartEvent;
import org.junit.jupiter.api.Test;

class BatchCartProducerTest {

    private final FakeCartEventSender json = new FakeCartEventSender();
    private final FakeCartEventSender string = new FakeCartEventSender();

    private BatchCartProducer producer(int chunkSize, Duration sendTimeout) {
        return new BatchCartProducer(
                TestFixtures.senders(ProducerMode.BATCH, json, string),
                TestFixtures.resolver(),
                TestFixtures.producerProps(chunkSize, sendTimeout, Duration.ofSeconds(1), 100, 1000));
    }

    @Test
    void publishesTheWholeListToTheBatchTopic() {
        List<CartEvent> events = TestFixtures.events("c", 5);

        BatchPublishResult result = producer(100, Duration.ofSeconds(5)).publishBatch(events, SerdeType.JSON_SCHEMA);

        assertThat(result.topic()).isEqualTo(TestFixtures.B_JSON);
        assertThat(result.requested()).isEqualTo(5);
        assertThat(result.succeeded()).isEqualTo(5);
        assertThat(result.failed()).isZero();
        assertThat(result.failures()).isEmpty();
        assertThat(json.events()).containsExactlyElementsOf(events);
        assertThat(string.sent).isEmpty();
    }

    @Test
    void stringSerdeUsesTheStringBatchTopic() {
        BatchPublishResult result = producer(100, Duration.ofSeconds(5))
                .publishBatch(TestFixtures.events("c", 2), SerdeType.STRING);

        assertThat(result.topic()).isEqualTo(TestFixtures.B_STRING);
        assertThat(string.topics()).containsExactly(TestFixtures.B_STRING);
        assertThat(json.sent).isEmpty();
    }

    @Test
    void sendsInChunksAndFlushesAfterEachChunk() {
        producer(2, Duration.ofSeconds(5)).publishBatch(TestFixtures.events("c", 5), SerdeType.JSON_SCHEMA);

        assertThat(json.sent).hasSize(5);
        assertThat(json.flushCount()).isEqualTo(3); // 2 + 2 + 1
    }

    @Test
    void oneFailingEventIsReportedAndDoesNotAbortTheRest() {
        List<CartEvent> events = TestFixtures.events("ok", 4);
        CartEvent bad = TestFixtures.event("bad");
        List<CartEvent> mixed = List.of(events.get(0), events.get(1), bad, events.get(2), events.get(3));
        json.failWhen = e -> "bad".equals(e.getCartId());

        BatchPublishResult result = producer(100, Duration.ofSeconds(5)).publishBatch(mixed, SerdeType.JSON_SCHEMA);

        assertThat(json.sent).hasSize(5);
        assertThat(result.succeeded()).isEqualTo(4);
        assertThat(result.failed()).isEqualTo(1);
        assertThat(result.failures()).singleElement().satisfies(failure -> {
            assertThat(failure.eventId()).isEqualTo(bad.getEventId());
            assertThat(failure.error()).contains("simulated failure");
        });
    }

    @Test
    void emptyBatchSendsNothing() {
        BatchPublishResult result = producer(10, Duration.ofSeconds(1)).publishBatch(List.of(), SerdeType.JSON_SCHEMA);

        assertThat(result.requested()).isZero();
        assertThat(json.sent).isEmpty();
        assertThat(json.flushCount()).isZero();
    }

    @Test
    void eventsThatAreNeverAcknowledgedAreReportedAfterTheTimeout() {
        json.neverAcknowledge = true;

        BatchPublishResult result = producer(10, Duration.ofMillis(150))
                .publishBatch(TestFixtures.events("c", 3), SerdeType.JSON_SCHEMA);

        assertThat(result.succeeded()).isZero();
        assertThat(result.failed()).isEqualTo(3);
        assertThat(result.failures()).allSatisfy(f -> assertThat(f.error()).contains("no acknowledgement"));
    }
}
