package io.github.alitalhacoban.orderfulfillment.order.dto;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;

import java.util.List;
import java.util.UUID;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record CreateOrderRequest(
        @JsonProperty("customerId") @NotNull UUID customerId,
        @JsonProperty("currency") @NotNull @Pattern(regexp = "^[A-Z]{3}$") String currency,
        @JsonProperty("items") @NotEmpty List<@NotNull @Valid OrderItemRequest> items) {
}
