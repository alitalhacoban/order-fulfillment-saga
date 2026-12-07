package io.github.alitalhacoban.orderfulfillment.order.mapper;

import io.github.alitalhacoban.orderfulfillment.common.events.command.ReserveStockCommand;
import io.github.alitalhacoban.orderfulfillment.order.dto.CreateOrderRequest;
import io.github.alitalhacoban.orderfulfillment.order.dto.OrderItemRequest;
import io.github.alitalhacoban.orderfulfillment.order.dto.OrderItemResponse;
import io.github.alitalhacoban.orderfulfillment.order.dto.OrderResponse;
import io.github.alitalhacoban.orderfulfillment.order.entity.Order;
import io.github.alitalhacoban.orderfulfillment.order.entity.OrderItem;
import org.springframework.stereotype.Component;

import java.time.Instant;

@Component
public class OrderMapper {

    public Order toEntity(CreateOrderRequest request, Instant now) {
        Order order = Order.create(request.customerId(), request.currency(), now);
        for (OrderItemRequest item : request.items()) {
            order.addItem(item.productId(), item.quantity(), item.unitPrice());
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

    private OrderItemResponse toItemResponse(OrderItem item) {
        return new OrderItemResponse(
                item.getId(), item.getProductId(), item.getQuantity(), item.getUnitPrice(), item.lineTotal());
    }
}
