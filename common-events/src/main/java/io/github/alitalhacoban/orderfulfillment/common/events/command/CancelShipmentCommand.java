package io.github.alitalhacoban.orderfulfillment.common.events.command;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.UUID;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record CancelShipmentCommand(@JsonProperty("orderId") UUID orderId) {

    public static final String EVENT_TYPE = "CancelShipmentCommand";
}
