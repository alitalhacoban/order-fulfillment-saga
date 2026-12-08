package io.github.alitalhacoban.orderfulfillment.order.exception;

import io.github.alitalhacoban.orderfulfillment.order.entity.OrderStatus;

import java.util.UUID;

public class InvalidStatusTransitionException extends RuntimeException {

    public InvalidStatusTransitionException(UUID orderId, OrderStatus from, OrderStatus to) {
        super("Order " + orderId + " cannot transition from " + from + " to " + to);
    }
}
