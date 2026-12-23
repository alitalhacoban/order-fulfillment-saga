package io.github.alitalhacoban.orderfulfillment.common.events;

public final class Topics {

    public static final String INVENTORY_RESERVE_STOCK_COMMAND = "inventory.reserve-stock.command.v1";
    public static final String INVENTORY_RELEASE_STOCK_COMMAND = "inventory.release-stock.command.v1";
    public static final String PAYMENT_PROCESS_PAYMENT_COMMAND = "payment.process-payment.command.v1";
    public static final String PAYMENT_REFUND_PAYMENT_COMMAND = "payment.refund-payment.command.v1";
    public static final String SHIPPING_CREATE_SHIPMENT_COMMAND = "shipping.create-shipment.command.v1";
    public static final String SHIPPING_CANCEL_SHIPMENT_COMMAND = "shipping.cancel-shipment.command.v1";

    public static final String INVENTORY_STOCK_RESERVED_REPLY = "inventory.stock-reserved.reply.v1";
    public static final String INVENTORY_STOCK_RESERVATION_FAILED_REPLY = "inventory.stock-reservation-failed.reply.v1";
    public static final String INVENTORY_STOCK_RELEASED_REPLY = "inventory.stock-released.reply.v1";
    public static final String PAYMENT_PAYMENT_COMPLETED_REPLY = "payment.payment-completed.reply.v1";
    public static final String PAYMENT_PAYMENT_FAILED_REPLY = "payment.payment-failed.reply.v1";
    public static final String PAYMENT_PAYMENT_REFUNDED_REPLY = "payment.payment-refunded.reply.v1";
    public static final String PAYMENT_PAYMENT_REFUND_FAILED_REPLY = "payment.payment-refund-failed.reply.v1";
    public static final String SHIPPING_SHIPMENT_CREATED_REPLY = "shipping.shipment-created.reply.v1";
    public static final String SHIPPING_SHIPMENT_FAILED_REPLY = "shipping.shipment-failed.reply.v1";
    public static final String SHIPPING_SHIPMENT_CANCELLED_REPLY = "shipping.shipment-cancelled.reply.v1";

    public static final String ORDER_ORDER_CONFIRMED_EVENT = "order.order-confirmed.event.v1";
    public static final String ORDER_ORDER_CANCELLED_EVENT = "order.order-cancelled.event.v1";

    private Topics() {
    }
}
