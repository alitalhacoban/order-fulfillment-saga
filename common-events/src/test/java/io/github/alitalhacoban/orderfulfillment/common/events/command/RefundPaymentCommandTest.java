package io.github.alitalhacoban.orderfulfillment.common.events.command;

import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class RefundPaymentCommandTest {

    private final JsonMapper jsonMapper = JsonMapper.builder().build();

    @Test
    void serialize_command_writesContractFieldNames() {
        RefundPaymentCommand command = new RefundPaymentCommand(UUID.fromString("11111111-1111-1111-1111-111111111111"));

        String json = jsonMapper.writeValueAsString(command);

        assertThat(json).isEqualTo("{\"orderId\":\"11111111-1111-1111-1111-111111111111\"}");
    }

    @Test
    void serialize_nullOrderId_omitsIt() {
        String json = jsonMapper.writeValueAsString(new RefundPaymentCommand(null));

        assertThat(json).isEqualTo("{}");
    }

    @Test
    void deserialize_json_roundTripsToEqualCommand() {
        RefundPaymentCommand command = new RefundPaymentCommand(UUID.randomUUID());

        RefundPaymentCommand read = jsonMapper.readValue(
                jsonMapper.writeValueAsString(command), RefundPaymentCommand.class);

        assertThat(read).isEqualTo(command);
    }
}
