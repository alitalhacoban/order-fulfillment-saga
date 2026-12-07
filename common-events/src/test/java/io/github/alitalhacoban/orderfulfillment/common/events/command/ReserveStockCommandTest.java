package io.github.alitalhacoban.orderfulfillment.common.events.command;

import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class ReserveStockCommandTest {

    private final JsonMapper jsonMapper = JsonMapper.builder().build();

    @Test
    void serialize_fullCommand_writesContractFieldNames() {
        UUID orderId = UUID.fromString("11111111-1111-1111-1111-111111111111");
        UUID productId = UUID.fromString("22222222-2222-2222-2222-222222222222");
        ReserveStockCommand command = new ReserveStockCommand(orderId, List.of(new ReserveStockCommand.Item(productId, 3)));

        String json = jsonMapper.writeValueAsString(command);

        assertThat(json).isEqualTo(
                "{\"orderId\":\"11111111-1111-1111-1111-111111111111\","
                        + "\"items\":[{\"productId\":\"22222222-2222-2222-2222-222222222222\",\"quantity\":3}]}");
    }

    @Test
    void serialize_nullFields_omitsThem() {
        ReserveStockCommand command = new ReserveStockCommand(null, List.of(new ReserveStockCommand.Item(null, 1)));

        String json = jsonMapper.writeValueAsString(command);

        assertThat(json).isEqualTo("{\"items\":[{\"quantity\":1}]}");
    }

    @Test
    void deserialize_json_roundTripsToEqualCommand() {
        ReserveStockCommand command = new ReserveStockCommand(
                UUID.randomUUID(), List.of(new ReserveStockCommand.Item(UUID.randomUUID(), 2)));

        ReserveStockCommand read = jsonMapper.readValue(jsonMapper.writeValueAsString(command), ReserveStockCommand.class);

        assertThat(read).isEqualTo(command);
    }
}
