package io.github.alitalhacoban.orderfulfillment.common.events.reply;

import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class StockReservationFailedTest {

    private final JsonMapper jsonMapper = JsonMapper.builder().build();

    @Test
    void serialize_reply_writesContractFieldNamesAndReasonCode() {
        StockReservationFailed reply = new StockReservationFailed(
                UUID.fromString("11111111-1111-1111-1111-111111111111"),
                StockReservationFailed.Reason.INSUFFICIENT_STOCK);

        String json = jsonMapper.writeValueAsString(reply);

        assertThat(json).isEqualTo(
                "{\"orderId\":\"11111111-1111-1111-1111-111111111111\",\"reason\":\"INSUFFICIENT_STOCK\"}");
    }

    @Test
    void serialize_nullFields_omitsThem() {
        StockReservationFailed reply = new StockReservationFailed(null, StockReservationFailed.Reason.PRODUCT_NOT_FOUND);

        String json = jsonMapper.writeValueAsString(reply);

        assertThat(json).isEqualTo("{\"reason\":\"PRODUCT_NOT_FOUND\"}");
    }

    @Test
    void deserialize_json_roundTripsToEqualReply() {
        StockReservationFailed reply = new StockReservationFailed(
                UUID.randomUUID(), StockReservationFailed.Reason.PRODUCT_NOT_FOUND);

        StockReservationFailed read = jsonMapper.readValue(
                jsonMapper.writeValueAsString(reply), StockReservationFailed.class);

        assertThat(read).isEqualTo(reply);
    }
}
