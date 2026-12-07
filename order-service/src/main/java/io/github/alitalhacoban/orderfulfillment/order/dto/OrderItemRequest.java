package io.github.alitalhacoban.orderfulfillment.order.dto;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Digits;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;

import java.math.BigDecimal;
import java.util.UUID;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record OrderItemRequest(
        @JsonProperty("productId") @NotNull UUID productId,
        @JsonProperty("quantity") @NotNull @Min(1) Integer quantity,
        @JsonProperty("unitPrice") @NotNull @DecimalMin(value = "0.00", inclusive = false) @Digits(integer = 17, fraction = 2)
        BigDecimal unitPrice) {
}
