package io.github.alitalhacoban.orderfulfillment.common.events.event;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.UUID;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record OrderCancelled(
        @JsonProperty("orderId") UUID orderId,
        @JsonProperty("customerId") UUID customerId) {

    public static final String EVENT_TYPE = "OrderCancelled";
}
