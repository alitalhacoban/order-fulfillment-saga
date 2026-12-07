package io.github.alitalhacoban.orderfulfillment.order.dto;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record FieldErrorResponse(
        @JsonProperty("field") String field,
        @JsonProperty("message") String message) {
}
