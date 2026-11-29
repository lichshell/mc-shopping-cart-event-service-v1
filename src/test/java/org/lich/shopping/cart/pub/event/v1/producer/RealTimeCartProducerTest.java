package org.lich.shopping.cart.pub.event.v1.producer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import org.lich.shopping.cart.pub.event.v1.model.CartEvent;
import org.junit.jupiter.api.Test;

class RealTimeCartProducerTest {

    private final FakeCartEventSender json = new FakeCartEventSender();
    private final FakeCartEventSender string = new FakeCartEventSender();
    private final RealTimeCartProducer producer = new RealTimeCartProducer(
            TestFixtures.senders(ProducerMode.REAL_TIME, json, string), TestFixtures.resolver());

    @Test
    void jsonSchemaSerde_goesToTheRealtimeJsonTopic() throws Exception {
        CartEvent event = TestFixtures.event("cart-1");

        PublishResult result = producer.publish(event, SerdeType.JSON_SCHEMA).get(1, TimeUnit.SECONDS);

        assertThat(json.sent).hasSize(1);
        assertThat(json.sent.get(0).topic()).isEqualTo(TestFixtures.RT_JSON);
        assertThat(json.sent.get(0).event()).isSameAs(event);
        assertThat(string.sent).isEmpty();
        assertThat(result.eventId()).isEqualTo(event.getEventId());
        assertThat(result.topic()).isEqualTo(TestFixtures.RT_JSON);
    }

    @Test
    void stringSerde_goesToTheRealtimeStringTopic() throws Exception {
        CartEvent event = TestFixtures.event("cart-2");

        PublishResult result = producer.publish(event, SerdeType.STRING).get(1, TimeUnit.SECONDS);

        assertThat(string.topics()).containsExactly(TestFixtures.RT_STRING);
        assertThat(json.sent).isEmpty();
        assertThat(result.topic()).isEqualTo(TestFixtures.RT_STRING);
    }

    @Test
    void everyEventIsSentImmediately_oneSendPerEvent_withoutWaitingForAFlush() {
        for (int i = 0; i < 3; i++) {
            producer.publish(TestFixtures.event("cart-" + i), SerdeType.JSON_SCHEMA);
        }

        assertThat(json.sent).hasSize(3);
        assertThat(json.flushCount()).isZero(); // real-time relies on linger.ms=0, not on explicit flushes
    }

    @Test
    void senderFailureCompletesTheFutureExceptionally() {
        json.failWhen = e -> true;

        assertThatThrownBy(() -> producer.publish(TestFixtures.event("cart-x"), SerdeType.JSON_SCHEMA).get(1, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasRootCauseMessage("simulated failure for " + json.sent.get(0).event().getEventId());
    }
}
