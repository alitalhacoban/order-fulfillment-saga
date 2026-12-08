package io.github.alitalhacoban.orderfulfillment.order.service;

import io.github.alitalhacoban.orderfulfillment.common.events.MessageEnvelope;
import io.github.alitalhacoban.orderfulfillment.common.events.MessageMetadata;
import io.github.alitalhacoban.orderfulfillment.common.events.Topics;
import io.github.alitalhacoban.orderfulfillment.common.events.command.ReserveStockCommand;
import io.github.alitalhacoban.orderfulfillment.order.dto.CreateOrderRequest;
import io.github.alitalhacoban.orderfulfillment.order.dto.OrderItemRequest;
import io.github.alitalhacoban.orderfulfillment.order.dto.OrderResponse;
import io.github.alitalhacoban.orderfulfillment.order.entity.Order;
import io.github.alitalhacoban.orderfulfillment.order.exception.InvalidOrderException;
import io.github.alitalhacoban.orderfulfillment.order.exception.OrderNotFoundException;
import io.github.alitalhacoban.orderfulfillment.order.mapper.OrderMapper;
import io.github.alitalhacoban.orderfulfillment.order.messaging.OutboxWriter;
import io.github.alitalhacoban.orderfulfillment.order.repository.OrderRepository;
import io.github.alitalhacoban.orderfulfillment.order.saga.OrderStateMachine;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Clock;
import java.time.Instant;
import java.util.HashSet;
import java.util.Set;
import java.util.UUID;

@Slf4j
@Service
@RequiredArgsConstructor
public class OrderService {

    static final String ORDER_AGGREGATE_TYPE = "Order";

    private final OrderRepository orderRepository;
    private final OutboxWriter outboxWriter;
    private final OrderMapper orderMapper;
    private final OrderStateMachine orderStateMachine;
    private final Clock clock;

    @Transactional
    public OrderResponse createOrder(CreateOrderRequest request) {
        rejectDuplicateProducts(request);
        Order order = orderRepository.save(orderMapper.toEntity(request, Instant.now(clock)));
        orderStateMachine.start(order);
        ReserveStockCommand command =orderMapper.toReserveStockCommand(order);
        MessageMetadata metadata = MessageMetadata.create(order.getId(), ReserveStockCommand.EVENT_TYPE, clock);
        outboxWriter.save(
                Topics.INVENTORY_RESERVE_STOCK_COMMAND,
                ORDER_AGGREGATE_TYPE,
                order.getId(),
                new MessageEnvelope<>(metadata, command));
        log.info("Order {} created with {} item(s)", order.getId(), order.getItems().size());
        return orderMapper.toResponse(order);
    }

    @Transactional(readOnly = true)
    public OrderResponse getOrder(UUID orderId) {
        return orderRepository.findWithItemsById(orderId)
                .map(orderMapper::toResponse)
                .orElseThrow(() -> new OrderNotFoundException(orderId));
    }

    private void rejectDuplicateProducts(CreateOrderRequest request) {
        Set<UUID> productIds = new HashSet<>();
        for (OrderItemRequest item : request.items()) {
            if (!productIds.add(item.productId())) {
                throw new InvalidOrderException("Product " + item.productId() + " appears more than once");
            }
        }
    }
}
