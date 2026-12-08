package io.github.alitalhacoban.orderfulfillment.common.events.reply;

import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class PaymentFailedTest {

    private final JsonMapper jsonMapper = JsonMapper.builder().build();

    @Test
    void serialize_reply_writesContractFieldNamesAndReasonCode() {
        PaymentFailed reply = new PaymentFailed(
                UUID.fromString("11111111-1111-1111-1111-111111111111"), PaymentFailed.Reason.DECLINED);

        String json = jsonMapper.writeValueAsString(reply);

        assertThat(json).isEqualTo(
                "{\"orderId\":\"11111111-1111-1111-1111-111111111111\",\"reason\":\"DECLINED\"}");
    }

    @Test
    void serialize_nullFields_omitsThem() {
        String json = jsonMapper.writeValueAsString(new PaymentFailed(null, PaymentFailed.Reason.DECLINED));

        assertThat(json).isEqualTo("{\"reason\":\"DECLINED\"}");
    }

    @Test
    void deserialize_json_roundTripsToEqualReply() {
        PaymentFailed reply = new PaymentFailed(UUID.randomUUID(), PaymentFailed.Reason.DECLINED);

        PaymentFailed read = jsonMapper.readValue(jsonMapper.writeValueAsString(reply), PaymentFailed.class);

        assertThat(read).isEqualTo(reply);
    }
}
