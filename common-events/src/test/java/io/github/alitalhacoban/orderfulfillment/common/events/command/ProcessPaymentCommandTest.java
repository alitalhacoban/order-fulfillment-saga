package io.github.alitalhacoban.orderfulfillment.common.events.command;

import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class ProcessPaymentCommandTest {

    private final JsonMapper jsonMapper = JsonMapper.builder().build();

    @Test
    void serialize_command_writesContractFieldNames() {
        ProcessPaymentCommand command = new ProcessPaymentCommand(
                UUID.fromString("11111111-1111-1111-1111-111111111111"), new BigDecimal("26.00"), "EUR");

        String json = jsonMapper.writeValueAsString(command);

        assertThat(json).isEqualTo(
                "{\"orderId\":\"11111111-1111-1111-1111-111111111111\",\"amount\":26.00,\"currency\":\"EUR\"}");
    }

    @Test
    void serialize_nullFields_omitsThem() {
        String json = jsonMapper.writeValueAsString(new ProcessPaymentCommand(null, null, "EUR"));

        assertThat(json).isEqualTo("{\"currency\":\"EUR\"}");
    }

    @Test
    void deserialize_json_roundTripsToEqualCommand() {
        ProcessPaymentCommand command = new ProcessPaymentCommand(UUID.randomUUID(), new BigDecimal("10.01"), "EUR");

        ProcessPaymentCommand read = jsonMapper.readValue(
                jsonMapper.writeValueAsString(command), ProcessPaymentCommand.class);

        assertThat(read).isEqualTo(command);
    }
}
