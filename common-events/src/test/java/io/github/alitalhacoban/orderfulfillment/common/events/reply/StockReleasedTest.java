package io.github.alitalhacoban.orderfulfillment.common.events.reply;

import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class StockReleasedTest {

    private final JsonMapper jsonMapper = JsonMapper.builder().build();

    @Test
    void serialize_reply_writesContractFieldNames() {
        StockReleased reply = new StockReleased(UUID.fromString("11111111-1111-1111-1111-111111111111"));

        String json = jsonMapper.writeValueAsString(reply);

        assertThat(json).isEqualTo("{\"orderId\":\"11111111-1111-1111-1111-111111111111\"}");
    }

    @Test
    void deserialize_json_roundTripsToEqualReply() {
        StockReleased reply = new StockReleased(UUID.randomUUID());

        StockReleased read = jsonMapper.readValue(jsonMapper.writeValueAsString(reply), StockReleased.class);

        assertThat(read).isEqualTo(reply);
    }
}
