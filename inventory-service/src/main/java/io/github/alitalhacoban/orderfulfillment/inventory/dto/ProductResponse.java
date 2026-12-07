package io.github.alitalhacoban.orderfulfillment.inventory.dto;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.math.BigDecimal;
import java.util.UUID;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record ProductResponse(
        @JsonProperty("id") UUID id,
        @JsonProperty("sku") String sku,
        @JsonProperty("name") String name,
        @JsonProperty("unitPrice") BigDecimal unitPrice,
        @JsonProperty("currency") String currency,
        @JsonProperty("availableQuantity") Integer availableQuantity) {
}
