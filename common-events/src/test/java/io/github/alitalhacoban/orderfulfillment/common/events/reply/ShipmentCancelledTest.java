package io.github.alitalhacoban.orderfulfillment.common.events.reply;

import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class ShipmentCancelledTest {

    private final JsonMapper jsonMapper = JsonMapper.builder().build();

    @Test
    void serialize_reply_writesContractFieldNames() {
        ShipmentCancelled reply = new ShipmentCancelled(UUID.fromString("11111111-1111-1111-1111-111111111111"));

        String json = jsonMapper.writeValueAsString(reply);

        assertThat(json).isEqualTo("{\"orderId\":\"11111111-1111-1111-1111-111111111111\"}");
    }

    @Test
    void deserialize_json_roundTripsToEqualReply() {
        ShipmentCancelled reply = new ShipmentCancelled(UUID.randomUUID());

        ShipmentCancelled read = jsonMapper.readValue(jsonMapper.writeValueAsString(reply), ShipmentCancelled.class);

        assertThat(read).isEqualTo(reply);
    }
}
