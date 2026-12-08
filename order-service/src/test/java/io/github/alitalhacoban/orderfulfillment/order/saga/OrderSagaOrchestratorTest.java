package io.github.alitalhacoban.orderfulfillment.order.saga;

import io.github.alitalhacoban.orderfulfillment.common.events.MessageEnvelope;
import io.github.alitalhacoban.orderfulfillment.common.events.MessageMetadata;
import io.github.alitalhacoban.orderfulfillment.common.events.Topics;
import io.github.alitalhacoban.orderfulfillment.common.events.command.CreateShipmentCommand;
import io.github.alitalhacoban.orderfulfillment.common.events.command.ProcessPaymentCommand;
import io.github.alitalhacoban.orderfulfillment.common.events.command.ReserveStockCommand;
import io.github.alitalhacoban.orderfulfillment.common.events.event.OrderConfirmed;
import io.github.alitalhacoban.orderfulfillment.common.events.reply.PaymentCompleted;
import io.github.alitalhacoban.orderfulfillment.common.events.reply.ShipmentCreated;
import io.github.alitalhacoban.orderfulfillment.common.events.reply.StockReserved;
import io.github.alitalhacoban.orderfulfillment.order.entity.Order;
import io.github.alitalhacoban.orderfulfillment.order.entity.OrderStatus;
import io.github.alitalhacoban.orderfulfillment.order.exception.InvalidMessageException;
import io.github.alitalhacoban.orderfulfillment.order.mapper.OrderMapper;
import io.github.alitalhacoban.orderfulfillment.order.messaging.OutboxWriter;
import io.github.alitalhacoban.orderfulfillment.order.repository.OrderRepository;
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
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class OrderSagaOrchestratorTest {

    private static final Instant NOW = Instant.parse("2026-12-08T10:00:00Z");

    @Mock
    private OrderRepository orderRepository;

    @Mock
    private OrderStateMachine orderStateMachine;

    @Mock
    private OutboxWriter outboxWriter;

    private OrderSagaOrchestrator orchestrator;

    private UUID productId;
    private UUID correlationId;

    @BeforeEach
    void setUp() {
        orchestrator = new OrderSagaOrchestrator(
                orderRepository, orderStateMachine, outboxWriter, new OrderMapper(), Clock.fixed(NOW, ZoneOffset.UTC));
        productId = UUID.randomUUID();
        correlationId = UUID.randomUUID();
    }

    @Test
    void start_newOrder_startsStateMachineAndWritesReserveStockCommand() {
        Order order = orderIn(OrderStatus.PENDING);

        orchestrator.start(order);

        verify(orderStateMachine).start(order);
        MessageEnvelope<?> envelope = capturedEnvelope(Topics.INVENTORY_RESERVE_STOCK_COMMAND, order.getId());
        assertThat(envelope.metadata().correlationId()).isEqualTo(order.getId());
        assertThat(envelope.metadata().eventType()).isEqualTo(ReserveStockCommand.EVENT_TYPE);
        assertThat(envelope.metadata().occurredAt()).isEqualTo(NOW);
        assertThat(envelope.payload()).isEqualTo(
                new ReserveStockCommand(order.getId(), List.of(new ReserveStockCommand.Item(productId, 2))));
    }

    @Test
    void onStockReserved_pendingOrder_transitionsAndWritesProcessPaymentCommand() {
        Order order = stored(orderIn(OrderStatus.PENDING));

        orchestrator.onStockReserved(envelope(StockReserved.EVENT_TYPE, new StockReserved(order.getId())));

        verify(orderStateMachine).transition(order, OrderStatus.STOCK_RESERVED, null);
        MessageEnvelope<?> envelope = capturedEnvelope(Topics.PAYMENT_PROCESS_PAYMENT_COMMAND, order.getId());
        assertThat(envelope.metadata().correlationId()).isEqualTo(correlationId);
        assertThat(envelope.metadata().eventType()).isEqualTo(ProcessPaymentCommand.EVENT_TYPE);
        assertThat(envelope.payload()).isEqualTo(
                new ProcessPaymentCommand(order.getId(), order.getTotalAmount(), "EUR"));
    }

    @Test
    void onPaymentCompleted_stockReservedOrder_transitionsAndWritesCreateShipmentCommand() {
        Order order = stored(orderIn(OrderStatus.STOCK_RESERVED));

        orchestrator.onPaymentCompleted(envelope(PaymentCompleted.EVENT_TYPE, new PaymentCompleted(order.getId())));

        verify(orderStateMachine).transition(order, OrderStatus.PAID, null);
        MessageEnvelope<?> envelope = capturedEnvelope(Topics.SHIPPING_CREATE_SHIPMENT_COMMAND, order.getId());
        assertThat(envelope.metadata().eventType()).isEqualTo(CreateShipmentCommand.EVENT_TYPE);
        assertThat(envelope.payload()).isEqualTo(new CreateShipmentCommand(
                order.getId(), List.of(new CreateShipmentCommand.Item(productId, 2))));
    }

    @Test
    void onShipmentCreated_paidOrder_confirmsStoresTrackingNumberAndWritesOrderConfirmed() {
        Order order = stored(orderIn(OrderStatus.PAID));

        orchestrator.onShipmentCreated(envelope(ShipmentCreated.EVENT_TYPE,
                new ShipmentCreated(order.getId(), "SHP-0123456789AB")));

        assertThat(order.getTrackingNumber()).isEqualTo("SHP-0123456789AB");
        verify(orderStateMachine).transition(order, OrderStatus.CONFIRMED, null);
        MessageEnvelope<?> envelope = capturedEnvelope(Topics.ORDER_ORDER_CONFIRMED_EVENT, order.getId());
        assertThat(envelope.metadata().eventType()).isEqualTo(OrderConfirmed.EVENT_TYPE);
        assertThat(envelope.payload()).isEqualTo(
                new OrderConfirmed(order.getId(), order.getCustomerId(), "SHP-0123456789AB"));
    }

    @Test
    void onStockReserved_cancelledOrder_skipsWithoutCommand() {
        Order order = stored(orderIn(OrderStatus.CANCELLED));

        orchestrator.onStockReserved(envelope(StockReserved.EVENT_TYPE, new StockReserved(order.getId())));

        verifyNoInteractions(orderStateMachine, outboxWriter);
    }

    @Test
    void onPaymentCompleted_alreadyPaidOrder_skipsWithoutCommand() {
        Order order = stored(orderIn(OrderStatus.PAID));

        orchestrator.onPaymentCompleted(envelope(PaymentCompleted.EVENT_TYPE, new PaymentCompleted(order.getId())));

        verifyNoInteractions(orderStateMachine, outboxWriter);
    }

    @Test
    void onPaymentCompleted_unknownOrder_throwsInvalidMessageException() {
        UUID orderId = UUID.randomUUID();
        when(orderRepository.findWithItemsById(orderId)).thenReturn(Optional.empty());

        assertThatThrownBy(() -> orchestrator.onPaymentCompleted(
                envelope(PaymentCompleted.EVENT_TYPE, new PaymentCompleted(orderId))))
                .isInstanceOf(InvalidMessageException.class)
                .hasMessageContaining(orderId.toString());
        verifyNoInteractions(orderStateMachine, outboxWriter);
    }

    @Test
    void onStockReserved_nullOrderId_throwsInvalidMessageException() {
        assertThatThrownBy(() -> orchestrator.onStockReserved(
                envelope(StockReserved.EVENT_TYPE, new StockReserved(null))))
                .isInstanceOf(InvalidMessageException.class);
        verifyNoInteractions(orderRepository, orderStateMachine, outboxWriter);
    }

    @Test
    void onShipmentCreated_nullTrackingNumber_throwsInvalidMessageException() {
        assertThatThrownBy(() -> orchestrator.onShipmentCreated(
                envelope(ShipmentCreated.EVENT_TYPE, new ShipmentCreated(UUID.randomUUID(), null))))
                .isInstanceOf(InvalidMessageException.class);
        verifyNoInteractions(orderRepository, orderStateMachine, outboxWriter);
    }

    private Order orderIn(OrderStatus status) {
        Order order = Order.create(UUID.randomUUID(), "EUR", NOW);
        order.addItem(productId, 2, new BigDecimal("10.50"));
        order.setStatus(status);
        return order;
    }

    private Order stored(Order order) {
        when(orderRepository.findWithItemsById(order.getId())).thenReturn(Optional.of(order));
        return order;
    }

    private <T> MessageEnvelope<T> envelope(String eventType, T payload) {
        return new MessageEnvelope<>(new MessageMetadata(UUID.randomUUID(), correlationId, eventType, NOW), payload);
    }

    private MessageEnvelope<?> capturedEnvelope(String topic, UUID orderId) {
        ArgumentCaptor<MessageEnvelope<?>> captor = ArgumentCaptor.captor();
        verify(outboxWriter).save(eq(topic), eq("Order"), eq(orderId), captor.capture());
        return captor.getValue();
    }
}
