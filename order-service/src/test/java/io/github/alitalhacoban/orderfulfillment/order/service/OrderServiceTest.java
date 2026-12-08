package io.github.alitalhacoban.orderfulfillment.order.service;

import io.github.alitalhacoban.orderfulfillment.common.events.MessageEnvelope;
import io.github.alitalhacoban.orderfulfillment.common.events.Topics;
import io.github.alitalhacoban.orderfulfillment.common.events.command.ReserveStockCommand;
import io.github.alitalhacoban.orderfulfillment.order.dto.CreateOrderRequest;
import io.github.alitalhacoban.orderfulfillment.order.dto.OrderItemRequest;
import io.github.alitalhacoban.orderfulfillment.order.dto.OrderResponse;
import io.github.alitalhacoban.orderfulfillment.order.entity.Order;
import io.github.alitalhacoban.orderfulfillment.order.entity.OrderStatus;
import io.github.alitalhacoban.orderfulfillment.order.exception.InvalidOrderException;
import io.github.alitalhacoban.orderfulfillment.order.exception.OrderNotFoundException;
import io.github.alitalhacoban.orderfulfillment.order.mapper.OrderMapper;
import io.github.alitalhacoban.orderfulfillment.order.messaging.OutboxWriter;
import io.github.alitalhacoban.orderfulfillment.order.repository.OrderRepository;
import io.github.alitalhacoban.orderfulfillment.order.saga.OrderStateMachine;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class OrderServiceTest {

    private static final Instant NOW = Instant.parse("2026-12-07T10:15:30Z");

    @Mock
    private OrderRepository orderRepository;

    @Mock
    private OutboxWriter outboxWriter;

    @Mock
    private OrderStateMachine orderStateMachine;

    private OrderService orderService;

    @BeforeEach
    void setUp() {
        orderService = new OrderService(
                orderRepository, outboxWriter, new OrderMapper(), orderStateMachine, Clock.fixed(NOW, ZoneOffset.UTC));
    }

    @Test
    void createOrder_validRequest_savesOrderAndWritesReserveStockCommand() {
        when(orderRepository.save(any(Order.class))).thenAnswer(invocation -> invocation.getArgument(0));
        UUID productId = UUID.randomUUID();
        CreateOrderRequest request = new CreateOrderRequest(UUID.randomUUID(), "EUR",
                List.of(new OrderItemRequest(productId, 2, new BigDecimal("10.00"))));

        OrderResponse response = orderService.createOrder(request);

        assertThat(response.status()).isEqualTo(OrderStatus.PENDING);
        assertThat(response.totalAmount()).isEqualByComparingTo("20.00");
        assertThat(response.createdAt()).isEqualTo(NOW);
        @SuppressWarnings("unchecked")
        ArgumentCaptor<MessageEnvelope<ReserveStockCommand>> envelopeCaptor = ArgumentCaptor.forClass(MessageEnvelope.class);
        verify(outboxWriter).save(
                eq(Topics.INVENTORY_RESERVE_STOCK_COMMAND), eq("Order"), eq(response.id()), envelopeCaptor.capture());
        MessageEnvelope<ReserveStockCommand> envelope = envelopeCaptor.getValue();
        assertThat(envelope.metadata().correlationId()).isEqualTo(response.id());
        assertThat(envelope.metadata().eventType()).isEqualTo(ReserveStockCommand.EVENT_TYPE);
        assertThat(envelope.metadata().occurredAt()).isEqualTo(NOW);
        assertThat(envelope.payload().orderId()).isEqualTo(response.id());
        assertThat(envelope.payload().items()).containsExactly(new ReserveStockCommand.Item(productId, 2));
        ArgumentCaptor<Order> orderCaptor = ArgumentCaptor.forClass(Order.class);
        verify(orderStateMachine).start(orderCaptor.capture());
        assertThat(orderCaptor.getValue().getId()).isEqualTo(response.id());
    }

    @Test
    void createOrder_duplicateProduct_throwsInvalidOrderException() {
        UUID productId = UUID.randomUUID();
        CreateOrderRequest request = new CreateOrderRequest(UUID.randomUUID(), "EUR", List.of(
                new OrderItemRequest(productId, 1, new BigDecimal("1.00")),
                new OrderItemRequest(productId, 2, new BigDecimal("1.00"))));

        assertThatThrownBy(() -> orderService.createOrder(request))
                .isInstanceOf(InvalidOrderException.class)
                .hasMessageContaining(productId.toString());
        verifyNoInteractions(orderRepository, outboxWriter, orderStateMachine);
    }

    @Test
    void getOrder_existingId_returnsMappedOrder() {
        Order order = Order.create(UUID.randomUUID(), "EUR", NOW);
        order.addItem(UUID.randomUUID(), 1, new BigDecimal("4.00"));
        when(orderRepository.findWithItemsById(order.getId())).thenReturn(Optional.of(order));

        OrderResponse response = orderService.getOrder(order.getId());

        assertThat(response.id()).isEqualTo(order.getId());
        assertThat(response.items()).hasSize(1);
    }

    @Test
    void getOrder_unknownId_throwsOrderNotFoundException() {
        UUID orderId = UUID.randomUUID();
        when(orderRepository.findWithItemsById(orderId)).thenReturn(Optional.empty());

        assertThatThrownBy(() -> orderService.getOrder(orderId))
                .isInstanceOf(OrderNotFoundException.class)
                .hasMessageContaining(orderId.toString());
    }
}
