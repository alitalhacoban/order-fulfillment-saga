package io.github.alitalhacoban.orderfulfillment.common.events.command;

import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class CreateShipmentCommandTest {

    private final JsonMapper jsonMapper = JsonMapper.builder().build();

    @Test
    void serialize_fullCommand_writesContractFieldNames() {
        UUID orderId = UUID.fromString("11111111-1111-1111-1111-111111111111");
        UUID productId = UUID.fromString("22222222-2222-2222-2222-222222222222");
        CreateShipmentCommand command = new CreateShipmentCommand(
                orderId, List.of(new CreateShipmentCommand.Item(productId, 3)));

        String json = jsonMapper.writeValueAsString(command);

        assertThat(json).isEqualTo(
                "{\"orderId\":\"11111111-1111-1111-1111-111111111111\","
                        + "\"items\":[{\"productId\":\"22222222-2222-2222-2222-222222222222\",\"quantity\":3}]}");
    }

    @Test
    void serialize_nullFields_omitsThem() {
        CreateShipmentCommand command = new CreateShipmentCommand(
                null, List.of(new CreateShipmentCommand.Item(null, 1)));

        String json = jsonMapper.writeValueAsString(command);

        assertThat(json).isEqualTo("{\"items\":[{\"quantity\":1}]}");
    }

    @Test
    void deserialize_json_roundTripsToEqualCommand() {
        CreateShipmentCommand command = new CreateShipmentCommand(
                UUID.randomUUID(), List.of(new CreateShipmentCommand.Item(UUID.randomUUID(), 2)));

        CreateShipmentCommand read = jsonMapper.readValue(
                jsonMapper.writeValueAsString(command), CreateShipmentCommand.class);

        assertThat(read).isEqualTo(command);
    }
}
