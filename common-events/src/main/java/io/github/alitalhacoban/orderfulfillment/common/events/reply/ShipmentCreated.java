package io.github.alitalhacoban.orderfulfillment.common.events.reply;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.UUID;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record ShipmentCreated(
        @JsonProperty("orderId") UUID orderId,
        @JsonProperty("trackingNumber") String trackingNumber) {

    public static final String EVENT_TYPE = "ShipmentCreated";
}
