package io.github.alitalhacoban.orderfulfillment.common.events.reply;

import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class ShipmentFailedTest {

    private final JsonMapper jsonMapper = JsonMapper.builder().build();

    @Test
    void serialize_reply_writesContractFieldNamesAndReasonCode() {
        ShipmentFailed reply = new ShipmentFailed(
                UUID.fromString("11111111-1111-1111-1111-111111111111"), ShipmentFailed.Reason.CAPACITY_EXCEEDED);

        String json = jsonMapper.writeValueAsString(reply);

        assertThat(json).isEqualTo(
                "{\"orderId\":\"11111111-1111-1111-1111-111111111111\",\"reason\":\"CAPACITY_EXCEEDED\"}");
    }

    @Test
    void serialize_nullFields_omitsThem() {
        String json = jsonMapper.writeValueAsString(new ShipmentFailed(null, ShipmentFailed.Reason.CAPACITY_EXCEEDED));

        assertThat(json).isEqualTo("{\"reason\":\"CAPACITY_EXCEEDED\"}");
    }

    @Test
    void deserialize_json_roundTripsToEqualReply() {
        ShipmentFailed reply = new ShipmentFailed(UUID.randomUUID(), ShipmentFailed.Reason.CAPACITY_EXCEEDED);

        ShipmentFailed read = jsonMapper.readValue(jsonMapper.writeValueAsString(reply), ShipmentFailed.class);

        assertThat(read).isEqualTo(reply);
    }
}
