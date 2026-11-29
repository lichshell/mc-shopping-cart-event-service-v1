package org.lich.shopping.cart.pub.event.v1.web;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import org.lich.shopping.cart.pub.event.v1.model.CartEvent;
import org.lich.shopping.cart.pub.event.v1.producer.BatchCartProducer;
import org.lich.shopping.cart.pub.event.v1.producer.BatchPublishResult;
import org.lich.shopping.cart.pub.event.v1.producer.MicroBatchCartProducer;
import org.lich.shopping.cart.pub.event.v1.producer.MicroBatchStats;
import org.lich.shopping.cart.pub.event.v1.producer.PublishResult;
import org.lich.shopping.cart.pub.event.v1.producer.RealTimeCartProducer;
import org.lich.shopping.cart.pub.event.v1.producer.SerdeType;
import org.apache.kafka.common.errors.SerializationException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

/** Controller wiring, validation and HTTP status mapping; producers are mocked. */
class ShoppingCartEventControllerTest {

    private static final String VALID_BODY = """
            {"cartId":"cart-1","customerId":"cust-1","eventType":"ITEM_ADDED","currency":"EUR",
             "items":[{"sku":"SKU-1","name":"Coffee","quantity":2,"unitPrice":12.50}]}""";

    private final RealTimeCartProducer realTime = mock(RealTimeCartProducer.class);
    private final BatchCartProducer batch = mock(BatchCartProducer.class);
    private final MicroBatchCartProducer microBatch = mock(MicroBatchCartProducer.class);
    private MockMvc mvc;

    @BeforeEach
    void setUp() {
        ShoppingCartEventFactory factory = new ShoppingCartEventFactory(Clock.fixed(Instant.parse("2026-11-25T00:00:00Z"), ZoneOffset.UTC));
        mvc = MockMvcBuilders.standaloneSetup(new ShoppingCartEventController(realTime, batch, microBatch, factory)).build();
    }

    @Test
    void realtime_returnsTheBrokerAck_andDefaultsToJsonSchemaSerde() throws Exception {
        when(realTime.publish(any(), eq(SerdeType.JSON_SCHEMA)))
                .thenReturn(CompletableFuture.completedFuture(new PublishResult("e-1", "rt-json", 1, 7L)));

        mvc.perform(post("/api/carts/events/realtime").contentType(MediaType.APPLICATION_JSON).content(VALID_BODY))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.topic").value("rt-json"))
                .andExpect(jsonPath("$.partition").value(1))
                .andExpect(jsonPath("$.offset").value(7));
    }

    @Test
    void realtime_buildsTheEventServerSide() throws Exception {
        when(realTime.publish(any(), any())).thenReturn(CompletableFuture.completedFuture(new PublishResult("e", "t", 0, 0)));

        mvc.perform(post("/api/carts/events/realtime?serde=STRING").contentType(MediaType.APPLICATION_JSON).content(VALID_BODY))
                .andExpect(status().isOk());

        ArgumentCaptor<CartEvent> captor = ArgumentCaptor.forClass(CartEvent.class);
        verify(realTime).publish(captor.capture(), eq(SerdeType.STRING));
        CartEvent event = captor.getValue();
        org.assertj.core.api.Assertions.assertThat(event.getEventId()).isNotBlank();
        org.assertj.core.api.Assertions.assertThat(event.getOccurredAt()).isEqualTo("2026-11-25T00:00:00Z");
        org.assertj.core.api.Assertions.assertThat(event.getTotalAmount()).isEqualByComparingTo("25.00");
    }

    @Test
    void realtime_invalidBodyIs400_andNothingIsPublished() throws Exception {
        mvc.perform(post("/api/carts/events/realtime").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"cartId\":\"\",\"currency\":\"euro\",\"items\":[]}"))
                .andExpect(status().isBadRequest());

        org.mockito.Mockito.verifyNoInteractions(realTime);
    }

    @Test
    void realtime_serializerRejectionIs422() throws Exception {
        when(realTime.publish(any(), any())).thenReturn(CompletableFuture.failedFuture(new SerializationException("schema violation")));

        mvc.perform(post("/api/carts/events/realtime").contentType(MediaType.APPLICATION_JSON).content(VALID_BODY))
                .andExpect(status().isUnprocessableEntity());
    }

    @Test
    void realtime_brokerFailureIs503() throws Exception {
        when(realTime.publish(any(), any())).thenReturn(CompletableFuture.failedFuture(new IllegalStateException("down")));

        mvc.perform(post("/api/carts/events/realtime").contentType(MediaType.APPLICATION_JSON).content(VALID_BODY))
                .andExpect(status().isServiceUnavailable());
    }

    @Test
    void batch_returnsPerEventOutcome() throws Exception {
        when(batch.publishBatch(any(), eq(SerdeType.JSON_SCHEMA)))
                .thenReturn(new BatchPublishResult("b-json", 2, 2, 0, List.of()));

        mvc.perform(post("/api/carts/events/batch").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"events\":[" + VALID_BODY + "," + VALID_BODY + "]}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.requested").value(2))
                .andExpect(jsonPath("$.succeeded").value(2));
    }

    @Test
    void batch_emptyListIs400() throws Exception {
        mvc.perform(post("/api/carts/events/batch").contentType(MediaType.APPLICATION_JSON).content("{\"events\":[]}"))
                .andExpect(status().isBadRequest());
    }

    @Test
    void microBatch_acceptedIs202() throws Exception {
        when(microBatch.submit(any(), eq(SerdeType.JSON_SCHEMA))).thenReturn(true);
        when(microBatch.stats()).thenReturn(new MicroBatchStats(1, 0, 0, 0));

        mvc.perform(post("/api/carts/events/micro-batch").contentType(MediaType.APPLICATION_JSON).content(VALID_BODY))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.buffer.queued").value(1));
    }

    @Test
    void microBatch_fullBufferIs429() throws Exception {
        when(microBatch.submit(any(), any())).thenReturn(false);

        mvc.perform(post("/api/carts/events/micro-batch").contentType(MediaType.APPLICATION_JSON).content(VALID_BODY))
                .andExpect(status().isTooManyRequests());
    }

    @Test
    void samples_batchPatternGeneratesTheRequestedCount() throws Exception {
        when(batch.publishBatch(any(), any())).thenReturn(new BatchPublishResult("b-string", 5, 5, 0, List.of()));

        mvc.perform(post("/api/carts/events/samples?pattern=BATCH&count=5&serde=STRING"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.succeeded").value(5));

        ArgumentCaptor<List<CartEvent>> captor = ArgumentCaptor.forClass(List.class);
        verify(batch).publishBatch(captor.capture(), eq(SerdeType.STRING));
        org.assertj.core.api.Assertions.assertThat(captor.getValue()).hasSize(5);
    }
}
