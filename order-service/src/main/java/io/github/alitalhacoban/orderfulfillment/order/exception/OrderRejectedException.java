package io.github.alitalhacoban.orderfulfillment.order.exception;

public class OrderRejectedException extends RuntimeException {

    public OrderRejectedException(String message) {
        super(message);
    }
}
