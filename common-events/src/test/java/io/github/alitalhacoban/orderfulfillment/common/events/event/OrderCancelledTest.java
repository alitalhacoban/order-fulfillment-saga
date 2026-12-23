package io.github.alitalhacoban.orderfulfillment.common.events.event;

import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class OrderCancelledTest {

    private final JsonMapper jsonMapper = JsonMapper.builder().build();

    @Test
    void serialize_event_writesContractFieldNames() {
        OrderCancelled event = new OrderCancelled(
                UUID.fromString("11111111-1111-1111-1111-111111111111"),
                UUID.fromString("22222222-2222-2222-2222-222222222222"));

        String json = jsonMapper.writeValueAsString(event);

        assertThat(json).isEqualTo("{\"orderId\":\"11111111-1111-1111-1111-111111111111\","
                + "\"customerId\":\"22222222-2222-2222-2222-222222222222\"}");
    }

    @Test
    void serialize_nullFields_omitsThem() {
        String json = jsonMapper.writeValueAsString(
                new OrderCancelled(UUID.fromString("11111111-1111-1111-1111-111111111111"), null));

        assertThat(json).isEqualTo("{\"orderId\":\"11111111-1111-1111-1111-111111111111\"}");
    }

    @Test
    void deserialize_json_roundTripsToEqualEvent() {
        OrderCancelled event = new OrderCancelled(UUID.randomUUID(), UUID.randomUUID());

        OrderCancelled read = jsonMapper.readValue(jsonMapper.writeValueAsString(event), OrderCancelled.class);

        assertThat(read).isEqualTo(event);
    }
}
