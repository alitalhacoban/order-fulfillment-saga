package io.github.alitalhacoban.orderfulfillment.order.mapper;

import io.github.alitalhacoban.orderfulfillment.common.events.command.CancelShipmentCommand;
import io.github.alitalhacoban.orderfulfillment.common.events.command.CreateShipmentCommand;
import io.github.alitalhacoban.orderfulfillment.common.events.command.ProcessPaymentCommand;
import io.github.alitalhacoban.orderfulfillment.common.events.command.RefundPaymentCommand;
import io.github.alitalhacoban.orderfulfillment.common.events.command.ReleaseStockCommand;
import io.github.alitalhacoban.orderfulfillment.common.events.command.ReserveStockCommand;
import io.github.alitalhacoban.orderfulfillment.common.events.event.OrderCancelled;
import io.github.alitalhacoban.orderfulfillment.common.events.event.OrderConfirmed;
import io.github.alitalhacoban.orderfulfillment.order.dto.CreateOrderRequest;
import io.github.alitalhacoban.orderfulfillment.order.dto.OrderItemRequest;
import io.github.alitalhacoban.orderfulfillment.order.dto.OrderItemResponse;
import io.github.alitalhacoban.orderfulfillment.order.dto.OrderResponse;
import io.github.alitalhacoban.orderfulfillment.order.entity.Order;
import io.github.alitalhacoban.orderfulfillment.order.entity.OrderItem;
import io.github.alitalhacoban.orderfulfillment.order.grpc.InventoryProduct;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

@Component
public class OrderMapper {

    public Order toEntity(
            UUID customerId, CreateOrderRequest request, Map<UUID, InventoryProduct> products, Instant now) {
        String currency = products.get(request.items().getFirst().productId()).currency();
        Order order = Order.create(customerId, currency, now);
        for (OrderItemRequest item : request.items()) {
            order.addItem(item.productId(), item.quantity(), products.get(item.productId()).unitPrice());
        }
        return order;
    }

    public OrderResponse toResponse(Order order) {
        return new OrderResponse(
                order.getId(),
                order.getCustomerId(),
                order.getStatus(),
                order.getTotalAmount(),
                order.getCurrency(),
                order.getTrackingNumber(),
                order.getItems().stream().map(this::toItemResponse).toList(),
                order.getCreatedAt(),
                order.getUpdatedAt());
    }

    public ReserveStockCommand toReserveStockCommand(Order order) {
        return new ReserveStockCommand(
                order.getId(),
                order.getItems().stream()
                        .map(item -> new ReserveStockCommand.Item(item.getProductId(), item.getQuantity()))
                        .toList());
    }

    public ProcessPaymentCommand toProcessPaymentCommand(Order order) {
        return new ProcessPaymentCommand(order.getId(), order.getTotalAmount(), order.getCurrency());
    }

    public CreateShipmentCommand toCreateShipmentCommand(Order order) {
        return new CreateShipmentCommand(
                order.getId(),
                order.getItems().stream()
                        .map(item -> new CreateShipmentCommand.Item(item.getProductId(), item.getQuantity()))
                        .toList());
    }

    public RefundPaymentCommand toRefundPaymentCommand(Order order) {
        return new RefundPaymentCommand(order.getId());
    }

    public ReleaseStockCommand toReleaseStockCommand(Order order) {
        return new ReleaseStockCommand(order.getId());
    }

    public CancelShipmentCommand toCancelShipmentCommand(Order order) {
        return new CancelShipmentCommand(order.getId());
    }

    public OrderConfirmed toOrderConfirmed(Order order) {
        return new OrderConfirmed(order.getId(), order.getCustomerId(), order.getTrackingNumber());
    }

    public OrderCancelled toOrderCancelled(Order order) {
        return new OrderCancelled(order.getId(), order.getCustomerId());
    }

    private OrderItemResponse toItemResponse(OrderItem item) {
        return new OrderItemResponse(
                item.getId(), item.getProductId(), item.getQuantity(), item.getUnitPrice(), item.lineTotal());
    }
}
