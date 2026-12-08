package io.github.alitalhacoban.orderfulfillment.order.entity;

public enum OrderStatus {
    PENDING,
    STOCK_RESERVED,
    PAID,
    CONFIRMED,
    CANCELLING,
    CANCELLED,
    CANCELLATION_FAILED;

    public boolean canTransitionTo(OrderStatus target) {
        return switch (this) {
            case PENDING -> target == STOCK_RESERVED || target == CANCELLED || target == CANCELLING;
            case STOCK_RESERVED -> target == PAID || target == CANCELLING;
            case PAID -> target == CONFIRMED || target == CANCELLING;
            case CANCELLING -> target == CANCELLED || target == CANCELLATION_FAILED;
            case CONFIRMED, CANCELLED, CANCELLATION_FAILED -> false;
        };
    }
}
