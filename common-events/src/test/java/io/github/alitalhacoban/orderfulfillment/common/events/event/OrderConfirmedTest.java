package io.github.alitalhacoban.orderfulfillment.common.events.event;

import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class OrderConfirmedTest {

    private final JsonMapper jsonMapper = JsonMapper.builder().build();

    @Test
    void serialize_event_writesContractFieldNames() {
        OrderConfirmed event = new OrderConfirmed(
                UUID.fromString("11111111-1111-1111-1111-111111111111"),
                UUID.fromString("22222222-2222-2222-2222-222222222222"),
                "SHP-0123456789AB");

        String json = jsonMapper.writeValueAsString(event);

        assertThat(json).isEqualTo("{\"orderId\":\"11111111-1111-1111-1111-111111111111\","
                + "\"customerId\":\"22222222-2222-2222-2222-222222222222\",\"trackingNumber\":\"SHP-0123456789AB\"}");
    }

    @Test
    void serialize_nullFields_omitsThem() {
        String json = jsonMapper.writeValueAsString(new OrderConfirmed(null, null, "SHP-0123456789AB"));

        assertThat(json).isEqualTo("{\"trackingNumber\":\"SHP-0123456789AB\"}");
    }

    @Test
    void deserialize_json_roundTripsToEqualEvent() {
        OrderConfirmed event = new OrderConfirmed(UUID.randomUUID(), UUID.randomUUID(), "SHP-0123456789AB");

        OrderConfirmed read = jsonMapper.readValue(jsonMapper.writeValueAsString(event), OrderConfirmed.class);

        assertThat(read).isEqualTo(event);
    }
}
