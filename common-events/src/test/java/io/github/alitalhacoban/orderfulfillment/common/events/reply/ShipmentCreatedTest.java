package io.github.alitalhacoban.orderfulfillment.common.events.reply;

import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class ShipmentCreatedTest {

    private final JsonMapper jsonMapper = JsonMapper.builder().build();

    @Test
    void serialize_reply_writesContractFieldNames() {
        ShipmentCreated reply = new ShipmentCreated(
                UUID.fromString("11111111-1111-1111-1111-111111111111"), "SHP-0123456789AB");

        String json = jsonMapper.writeValueAsString(reply);

        assertThat(json).isEqualTo(
                "{\"orderId\":\"11111111-1111-1111-1111-111111111111\",\"trackingNumber\":\"SHP-0123456789AB\"}");
    }

    @Test
    void serialize_nullFields_omitsThem() {
        String json = jsonMapper.writeValueAsString(new ShipmentCreated(null, "SHP-0123456789AB"));

        assertThat(json).isEqualTo("{\"trackingNumber\":\"SHP-0123456789AB\"}");
    }

    @Test
    void deserialize_json_roundTripsToEqualReply() {
        ShipmentCreated reply = new ShipmentCreated(UUID.randomUUID(), "SHP-0123456789AB");

        ShipmentCreated read = jsonMapper.readValue(jsonMapper.writeValueAsString(reply), ShipmentCreated.class);

        assertThat(read).isEqualTo(reply);
    }
}
