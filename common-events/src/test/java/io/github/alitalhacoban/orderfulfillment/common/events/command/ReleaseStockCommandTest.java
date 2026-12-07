package io.github.alitalhacoban.orderfulfillment.common.events.command;

import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class ReleaseStockCommandTest {

    private final JsonMapper jsonMapper = JsonMapper.builder().build();

    @Test
    void serialize_command_writesContractFieldNames() {
        ReleaseStockCommand command = new ReleaseStockCommand(UUID.fromString("11111111-1111-1111-1111-111111111111"));

        String json = jsonMapper.writeValueAsString(command);

        assertThat(json).isEqualTo("{\"orderId\":\"11111111-1111-1111-1111-111111111111\"}");
    }

    @Test
    void serialize_nullOrderId_omitsIt() {
        String json = jsonMapper.writeValueAsString(new ReleaseStockCommand(null));

        assertThat(json).isEqualTo("{}");
    }

    @Test
    void deserialize_json_roundTripsToEqualCommand() {
        ReleaseStockCommand command = new ReleaseStockCommand(UUID.randomUUID());

        ReleaseStockCommand read = jsonMapper.readValue(jsonMapper.writeValueAsString(command), ReleaseStockCommand.class);

        assertThat(read).isEqualTo(command);
    }
}
