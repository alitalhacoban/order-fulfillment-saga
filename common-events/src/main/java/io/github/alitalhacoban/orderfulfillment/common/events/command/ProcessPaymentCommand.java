package io.github.alitalhacoban.orderfulfillment.common.events.command;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.math.BigDecimal;
import java.util.UUID;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record ProcessPaymentCommand(
        @JsonProperty("orderId") UUID orderId,
        @JsonProperty("amount") BigDecimal amount,
        @JsonProperty("currency") String currency) {

    public static final String EVENT_TYPE = "ProcessPaymentCommand";
}
