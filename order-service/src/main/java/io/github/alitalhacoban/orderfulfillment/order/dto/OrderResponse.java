package io.github.alitalhacoban.orderfulfillment.order.dto;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import io.github.alitalhacoban.orderfulfillment.order.entity.OrderStatus;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record OrderResponse(
        @JsonProperty("id") UUID id,
        @JsonProperty("customerId") UUID customerId,
        @JsonProperty("status") OrderStatus status,
        @JsonProperty("totalAmount") BigDecimal totalAmount,
        @JsonProperty("currency") String currency,
        @JsonProperty("trackingNumber") String trackingNumber,
        @JsonProperty("items") List<OrderItemResponse> items,
        @JsonProperty("createdAt") Instant createdAt,
        @JsonProperty("updatedAt") Instant updatedAt) {
}
