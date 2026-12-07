package io.github.alitalhacoban.orderfulfillment.order.dto;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.math.BigDecimal;
import java.util.UUID;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record OrderItemResponse(
        @JsonProperty("id") UUID id,
        @JsonProperty("productId") UUID productId,
        @JsonProperty("quantity") Integer quantity,
        @JsonProperty("unitPrice") BigDecimal unitPrice,
        @JsonProperty("lineTotal") BigDecimal lineTotal) {
}
