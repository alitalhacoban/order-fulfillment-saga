package io.github.alitalhacoban.orderfulfillment.common.events.reply;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.UUID;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record ShipmentFailed(
        @JsonProperty("orderId") UUID orderId,
        @JsonProperty("reason") Reason reason) {

    public static final String EVENT_TYPE = "ShipmentFailed";

    public enum Reason {
        CAPACITY_EXCEEDED
    }
}
