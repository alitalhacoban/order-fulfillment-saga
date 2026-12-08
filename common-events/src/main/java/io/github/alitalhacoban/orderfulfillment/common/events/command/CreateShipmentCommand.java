package io.github.alitalhacoban.orderfulfillment.common.events.command;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.List;
import java.util.UUID;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record CreateShipmentCommand(
        @JsonProperty("orderId") UUID orderId,
        @JsonProperty("items") List<Item> items) {

    public static final String EVENT_TYPE = "CreateShipmentCommand";

    public CreateShipmentCommand {
        items = items == null ? null : List.copyOf(items);
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record Item(
            @JsonProperty("productId") UUID productId,
            @JsonProperty("quantity") Integer quantity) {
    }
}
