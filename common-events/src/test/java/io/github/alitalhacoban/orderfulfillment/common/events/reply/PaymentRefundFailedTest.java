package io.github.alitalhacoban.orderfulfillment.common.events.reply;

import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class PaymentRefundFailedTest {

    private final JsonMapper jsonMapper = JsonMapper.builder().build();

    @Test
    void serialize_reply_writesContractFieldNamesAndReasonCode() {
        PaymentRefundFailed reply = new PaymentRefundFailed(
                UUID.fromString("11111111-1111-1111-1111-111111111111"), PaymentRefundFailed.Reason.DECLINED);

        String json = jsonMapper.writeValueAsString(reply);

        assertThat(json).isEqualTo(
                "{\"orderId\":\"11111111-1111-1111-1111-111111111111\",\"reason\":\"DECLINED\"}");
    }

    @Test
    void serialize_nullFields_omitsThem() {
        String json = jsonMapper.writeValueAsString(new PaymentRefundFailed(null, PaymentRefundFailed.Reason.DECLINED));

        assertThat(json).isEqualTo("{\"reason\":\"DECLINED\"}");
    }

    @Test
    void deserialize_json_roundTripsToEqualReply() {
        PaymentRefundFailed reply = new PaymentRefundFailed(UUID.randomUUID(), PaymentRefundFailed.Reason.DECLINED);

        PaymentRefundFailed read = jsonMapper.readValue(
                jsonMapper.writeValueAsString(reply), PaymentRefundFailed.class);

        assertThat(read).isEqualTo(reply);
    }
}
