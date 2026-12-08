package io.github.alitalhacoban.orderfulfillment.common.events.command;

import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class CancelShipmentCommandTest {

    private final JsonMapper jsonMapper = JsonMapper.builder().build();

    @Test
    void serialize_command_writesContractFieldNames() {
        CancelShipmentCommand command = new CancelShipmentCommand(UUID.fromString("11111111-1111-1111-1111-111111111111"));

        String json = jsonMapper.writeValueAsString(command);

        assertThat(json).isEqualTo("{\"orderId\":\"11111111-1111-1111-1111-111111111111\"}");
    }

    @Test
    void serialize_nullOrderId_omitsIt() {
        String json = jsonMapper.writeValueAsString(new CancelShipmentCommand(null));

        assertThat(json).isEqualTo("{}");
    }

    @Test
    void deserialize_json_roundTripsToEqualCommand() {
        CancelShipmentCommand command = new CancelShipmentCommand(UUID.randomUUID());

        CancelShipmentCommand read = jsonMapper.readValue(
                jsonMapper.writeValueAsString(command), CancelShipmentCommand.class);

        assertThat(read).isEqualTo(command);
    }
}
