package org.lich.shopping.cart.pub.event.v1.producer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import org.lich.shopping.cart.pub.event.v1.model.CartEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.SerializationException;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

class KafkaCartEventSenderTest {

    private final ObjectMapper objectMapper = new ObjectMapper();

    @SuppressWarnings("unchecked")
    private <V> KafkaTemplate<String, V> templateAcknowledging() {
        KafkaTemplate<String, V> template = mock(KafkaTemplate.class);
        when(template.send(any(ProducerRecord.class))).thenAnswer(invocation -> {
            ProducerRecord<String, V> record = invocation.getArgument(0);
            RecordMetadata metadata = new RecordMetadata(new TopicPartition(record.topic(), 2), 41L, 0, 0L, 0, 0);
            return CompletableFuture.completedFuture(new SendResult<>(record, metadata));
        });
        return template;
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private <V> ProducerRecord<String, V> capturedRecord(KafkaTemplate<String, V> template) {
        ArgumentCaptor<ProducerRecord> captor = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(template).send(captor.capture());
        return captor.getValue();
    }

    @Test
    void jsonSchemaVariant_sendsThePojoKeyedByCartIdWithHeaders() throws Exception {
        KafkaTemplate<String, CartEvent> template = templateAcknowledging();
        KafkaCartEventSender<CartEvent> sender = new KafkaCartEventSender<>(template, Function.identity());
        CartEvent event = TestFixtures.event("cart-7");

        RecordMetadata metadata = sender.send("some-topic", event).get(1, TimeUnit.SECONDS);

        ProducerRecord<String, CartEvent> record = capturedRecord(template);
        assertThat(record.topic()).isEqualTo("some-topic");
        assertThat(record.key()).isEqualTo("cart-7");
        assertThat(record.value()).isSameAs(event);
        assertThat(new String(record.headers().lastHeader("event-id").value(), StandardCharsets.UTF_8)).isEqualTo(event.getEventId());
        assertThat(new String(record.headers().lastHeader("event-type").value(), StandardCharsets.UTF_8)).isEqualTo("ITEM_ADDED");
        assertThat(metadata.topic()).isEqualTo("some-topic");
        assertThat(metadata.partition()).isEqualTo(2);
        assertThat(metadata.offset()).isEqualTo(41L);
    }

    @Test
    void stringVariant_sendsTheEventAsAJsonString() throws Exception {
        KafkaTemplate<String, String> template = templateAcknowledging();
        KafkaCartEventSender<String> sender = new KafkaCartEventSender<>(template, e -> {
            try {
                return objectMapper.writeValueAsString(e);
            } catch (Exception ex) {
                throw new IllegalStateException(ex);
            }
        });
        CartEvent event = TestFixtures.event("cart-8");

        sender.send("string-topic", event).get(1, TimeUnit.SECONDS);

        ProducerRecord<String, String> record = capturedRecord(template);
        assertThat(record.key()).isEqualTo("cart-8");
        assertThat(objectMapper.readValue(record.value(), CartEvent.class)).isEqualTo(event);
        assertThat(record.value()).contains("\"cartId\":\"cart-8\"").contains("\"eventType\":\"ITEM_ADDED\"");
    }

    @Test
    @SuppressWarnings("unchecked")
    void aSynchronousSerializationErrorBecomesAFailedFuture_notAnException() {
        KafkaTemplate<String, CartEvent> template = mock(KafkaTemplate.class);
        when(template.send(any(ProducerRecord.class))).thenThrow(new SerializationException("violates schema"));
        KafkaCartEventSender<CartEvent> sender = new KafkaCartEventSender<>(template, Function.identity());

        CompletableFuture<RecordMetadata> future = sender.send("t", TestFixtures.event("cart-9"));

        assertThat(future).isCompletedExceptionally();
        assertThat(future.handle((r, t) -> t).join()).isInstanceOf(SerializationException.class);
    }

    @Test
    void anAsynchronousBrokerErrorPropagatesThroughTheFuture() {
        @SuppressWarnings("unchecked")
        KafkaTemplate<String, CartEvent> template = mock(KafkaTemplate.class);
        when(template.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("broker unavailable")));
        KafkaCartEventSender<CartEvent> sender = new KafkaCartEventSender<>(template, Function.identity());

        CompletableFuture<RecordMetadata> future = sender.send("t", TestFixtures.event("cart-10"));

        org.assertj.core.api.Assertions.assertThatThrownBy(() -> future.get(1, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasRootCauseMessage("broker unavailable");
    }

    @Test
    void mapperFailureIsAlsoReportedThroughTheFuture() {
        @SuppressWarnings("unchecked")
        KafkaTemplate<String, String> template = mock(KafkaTemplate.class);
        KafkaCartEventSender<String> sender = new KafkaCartEventSender<>(template, e -> {
            throw new IllegalStateException("cannot render");
        });

        assertThat(sender.send("t", TestFixtures.event("cart-11"))).isCompletedExceptionally();
    }

    @Test
    void flushDelegatesToTheTemplate() {
        @SuppressWarnings("unchecked")
        KafkaTemplate<String, CartEvent> template = mock(KafkaTemplate.class);

        new KafkaCartEventSender<>(template, Function.<CartEvent>identity()).flush();

        verify(template).flush();
    }
}
