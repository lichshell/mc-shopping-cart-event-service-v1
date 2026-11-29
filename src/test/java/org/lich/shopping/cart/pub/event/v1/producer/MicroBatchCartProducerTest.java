package org.lich.shopping.cart.pub.event.v1.producer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class MicroBatchCartProducerTest {

    private final FakeCartEventSender json = new FakeCartEventSender();
    private final FakeCartEventSender string = new FakeCartEventSender();
    private MicroBatchCartProducer producer;

    private MicroBatchCartProducer producer(Duration flushInterval, int maxBatchSize, int queueCapacity) {
        producer = new MicroBatchCartProducer(
                TestFixtures.senders(ProducerMode.MICRO_BATCH, json, string),
                TestFixtures.resolver(),
                TestFixtures.producerProps(100, Duration.ofSeconds(5), flushInterval, maxBatchSize, queueCapacity));
        return producer;
    }

    @AfterEach
    void tearDown() {
        if (producer != null) {
            producer.stop();
        }
    }

    @Test
    void submitOnlyBuffers_nothingIsSentUntilAFlush() {
        MicroBatchCartProducer p = producer(Duration.ofHours(1), 10, 100);

        assertThat(p.submit(TestFixtures.event("c-1"), SerdeType.JSON_SCHEMA)).isTrue();
        assertThat(p.submit(TestFixtures.event("c-2"), SerdeType.JSON_SCHEMA)).isTrue();

        assertThat(json.sent).isEmpty();
        assertThat(p.stats().queued()).isEqualTo(2);
    }

    @Test
    void flushPublishesEverythingBufferedToTheMicroBatchTopic() {
        MicroBatchCartProducer p = producer(Duration.ofHours(1), 10, 100);
        TestFixtures.events("c", 4).forEach(e -> p.submit(e, SerdeType.JSON_SCHEMA));

        int flushed = p.flush();

        assertThat(flushed).isEqualTo(4);
        assertThat(json.topics()).containsExactly(TestFixtures.MB_JSON);
        assertThat(json.sent).hasSize(4);
        assertThat(p.stats().queued()).isZero();
        assertThat(p.stats().delivered()).isEqualTo(4);
    }

    @Test
    void flushSlicesTheBufferIntoMaxBatchSizeChunks() {
        MicroBatchCartProducer p = producer(Duration.ofHours(1), 2, 100);
        TestFixtures.events("c", 5).forEach(e -> p.submit(e, SerdeType.JSON_SCHEMA));

        assertThat(p.flush()).isEqualTo(5);

        assertThat(json.flushCount()).isEqualTo(3); // slices of 2 + 2 + 1, each flushed
    }

    @Test
    void flushWithAnEmptyBufferDoesNothing() {
        MicroBatchCartProducer p = producer(Duration.ofHours(1), 10, 100);

        assertThat(p.flush()).isZero();
        assertThat(json.flushCount()).isZero();
    }

    @Test
    void eventsAreRoutedBySerde() {
        MicroBatchCartProducer p = producer(Duration.ofHours(1), 10, 100);
        p.submit(TestFixtures.event("a"), SerdeType.JSON_SCHEMA);
        p.submit(TestFixtures.event("b"), SerdeType.STRING);
        p.submit(TestFixtures.event("c"), SerdeType.STRING);

        p.flush();

        assertThat(json.topics()).containsExactly(TestFixtures.MB_JSON);
        assertThat(json.sent).hasSize(1);
        assertThat(string.topics()).containsExactly(TestFixtures.MB_STRING);
        assertThat(string.sent).hasSize(2);
    }

    @Test
    void aFullBufferRejectsNewEvents() {
        MicroBatchCartProducer p = producer(Duration.ofHours(1), 10, 2);

        assertThat(p.submit(TestFixtures.event("1"), SerdeType.JSON_SCHEMA)).isTrue();
        assertThat(p.submit(TestFixtures.event("2"), SerdeType.JSON_SCHEMA)).isTrue();
        assertThat(p.submit(TestFixtures.event("3"), SerdeType.JSON_SCHEMA)).isFalse();

        assertThat(p.stats().queued()).isEqualTo(2);
        assertThat(p.stats().rejected()).isEqualTo(1);
    }

    @Test
    void failedDeliveriesAreCountedAndDoNotStopTheFlush() {
        MicroBatchCartProducer p = producer(Duration.ofHours(1), 10, 100);
        json.failWhen = e -> "bad".equals(e.getCartId());
        p.submit(TestFixtures.event("ok-1"), SerdeType.JSON_SCHEMA);
        p.submit(TestFixtures.event("bad"), SerdeType.JSON_SCHEMA);
        p.submit(TestFixtures.event("ok-2"), SerdeType.JSON_SCHEMA);

        p.flush();

        assertThat(json.sent).hasSize(3);
        assertThat(p.stats().delivered()).isEqualTo(2);
        assertThat(p.stats().failed()).isEqualTo(1);
    }

    @Test
    void theTimerPublishesTheBufferWithoutAnyoneCallingFlush() {
        MicroBatchCartProducer p = producer(Duration.ofMillis(50), 100, 100);
        p.start();

        TestFixtures.events("c", 3).forEach(e -> p.submit(e, SerdeType.JSON_SCHEMA));

        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(json.sent).hasSize(3));
    }

    @Test
    void reachingMaxBatchSizeFlushesImmediately_withoutWaitingForTheTimer() {
        MicroBatchCartProducer p = producer(Duration.ofHours(1), 3, 100);
        p.start();

        TestFixtures.events("c", 3).forEach(e -> p.submit(e, SerdeType.JSON_SCHEMA));

        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(json.sent).hasSize(3));
    }

    @Test
    void stopPublishesWhatIsStillBuffered() {
        MicroBatchCartProducer p = producer(Duration.ofHours(1), 10, 100);
        p.submit(TestFixtures.event("c-1"), SerdeType.JSON_SCHEMA);
        p.submit(TestFixtures.event("c-2"), SerdeType.STRING);

        p.stop();

        assertThat(json.sent).hasSize(1);
        assertThat(string.sent).hasSize(1);
        assertThat(p.stats().queued()).isZero();
    }
}
