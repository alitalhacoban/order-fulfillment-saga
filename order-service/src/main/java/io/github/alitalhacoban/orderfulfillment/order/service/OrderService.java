package io.github.alitalhacoban.orderfulfillment.order.service;

import io.github.alitalhacoban.orderfulfillment.order.dto.CreateOrderRequest;
import io.github.alitalhacoban.orderfulfillment.order.dto.OrderItemRequest;
import io.github.alitalhacoban.orderfulfillment.order.dto.OrderResponse;
import io.github.alitalhacoban.orderfulfillment.order.entity.Order;
import io.github.alitalhacoban.orderfulfillment.order.exception.InvalidOrderException;
import io.github.alitalhacoban.orderfulfillment.order.exception.OrderNotFoundException;
import io.github.alitalhacoban.orderfulfillment.order.exception.OrderRejectedException;
import io.github.alitalhacoban.orderfulfillment.order.grpc.InventoryClient;
import io.github.alitalhacoban.orderfulfillment.order.grpc.InventoryProduct;
import io.github.alitalhacoban.orderfulfillment.order.mapper.OrderMapper;
import io.github.alitalhacoban.orderfulfillment.order.repository.OrderRepository;
import io.github.alitalhacoban.orderfulfillment.order.saga.OrderSagaOrchestrator;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Clock;
import java.time.Instant;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

@Slf4j
@Service
@RequiredArgsConstructor
public class OrderService {

    private final OrderRepository orderRepository;
    private final OrderMapper orderMapper;
    private final OrderSagaOrchestrator orderSagaOrchestrator;
    private final InventoryClient inventoryClient;
    private final Clock clock;

    @Transactional
    public OrderResponse createOrder(UUID customerId, CreateOrderRequest request) {
        Set<UUID> productIds = uniqueProductIds(request);
        Map<UUID, InventoryProduct> products = inventoryClient.getProducts(productIds);
        rejectUnfulfillableItems(request, products);
        Order order = orderRepository.save(orderMapper.toEntity(customerId, request, products, Instant.now(clock)));
        orderSagaOrchestrator.start(order);
        log.info("Order {} created with {} item(s)", order.getId(), order.getItems().size());
        return orderMapper.toResponse(order);
    }

    @Transactional(readOnly = true)
    public OrderResponse getOrder(UUID customerId, UUID orderId) {
        return orderRepository.findWithItemsByIdAndCustomerId(orderId, customerId)
                .map(orderMapper::toResponse)
                .orElseThrow(() -> new OrderNotFoundException(orderId));
    }

    private Set<UUID> uniqueProductIds(CreateOrderRequest request) {
        Set<UUID> productIds = new LinkedHashSet<>();
        for (OrderItemRequest item : request.items()) {
            if (!productIds.add(item.productId())) {
                throw new InvalidOrderException("Product " + item.productId() + " appears more than once");
            }
        }
        return productIds;
    }

    private void rejectUnfulfillableItems(CreateOrderRequest request, Map<UUID, InventoryProduct> products) {
        for (OrderItemRequest item : request.items()) {
            InventoryProduct product = products.get(item.productId());
            if (product == null) {
                throw new OrderRejectedException("Product " + item.productId() + " not found");
            }
            if (product.availableQuantity() < item.quantity()) {
                throw new OrderRejectedException("Insufficient stock for product " + item.productId()
                        + ": requested " + item.quantity() + ", available " + product.availableQuantity());
            }
        }
        if (products.values().stream().map(InventoryProduct::currency).distinct().count() > 1) {
            throw new OrderRejectedException("All products in an order must have the same currency");
        }
    }
}
