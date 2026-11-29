package org.lich.shopping.cart.pub.event.v1.producer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.InputStream;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;

import org.lich.shopping.cart.pub.event.v1.model.CartEvent;
import org.lich.shopping.cart.pub.event.v1.model.CartEventType;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.confluent.kafka.schemaregistry.json.JsonSchema;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/** Guards the contract: the POJO's JSON form must validate against the schema registered in Schema Registry. */
class CartEventSchemaTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static JsonSchema schema;

    @BeforeAll
    static void loadSchema() throws Exception {
        try (InputStream in = CartEventSchemaTest.class.getResourceAsStream("/schemas/cart-event.schema.json")) {
            assertThat(in).as("schema on classpath").isNotNull();
            schema = new JsonSchema(new String(in.readAllBytes(), StandardCharsets.UTF_8));
        }
    }

    private static JsonNode json(CartEvent event) {
        return MAPPER.valueToTree(event);
    }

    @Test
    void aWellFormedEventValidates() throws Exception {
        schema.validate(json(TestFixtures.event("cart-1")));
    }

    @Test
    void everyEventTypeInTheEnumIsAcceptedByTheSchema() throws Exception {
        for (CartEventType type : CartEventType.values()) {
            CartEvent event = TestFixtures.event("cart-1");
            event.setEventType(type);
            schema.validate(json(event));
        }
    }

    @Test
    void aBadCurrencyIsRejected() throws Exception {
        CartEvent event = TestFixtures.event("cart-1");
        event.setCurrency("euro");

        assertThatThrownBy(() -> schema.validate(json(event))).isInstanceOf(Exception.class);
    }

    @Test
    void aMissingCartIdIsRejected() throws Exception {
        CartEvent event = TestFixtures.event("cart-1");
        event.setCartId(null);

        assertThatThrownBy(() -> schema.validate(json(event))).isInstanceOf(Exception.class);
    }

    @Test
    void aNegativeTotalIsRejected() throws Exception {
        CartEvent event = TestFixtures.event("cart-1");
        event.setTotalAmount(new BigDecimal("-1"));

        assertThatThrownBy(() -> schema.validate(json(event))).isInstanceOf(Exception.class);
    }

    @Test
    void aZeroQuantityItemIsRejected() throws Exception {
        CartEvent event = TestFixtures.event("cart-1");
        event.getItems().get(0).setQuantity(0);

        assertThatThrownBy(() -> schema.validate(json(event))).isInstanceOf(Exception.class);
    }
}
