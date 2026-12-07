package io.github.alitalhacoban.orderfulfillment.order.exception;

import lombok.Getter;

import java.util.UUID;

@Getter
public class OrderNotFoundException extends RuntimeException {

    private final UUID orderId;

    public OrderNotFoundException(UUID orderId) {
        super("Order " + orderId + " not found");
        this.orderId = orderId;
    }
}
