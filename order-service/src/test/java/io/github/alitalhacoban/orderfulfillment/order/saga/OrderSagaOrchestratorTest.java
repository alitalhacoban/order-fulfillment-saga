package io.github.alitalhacoban.orderfulfillment.order.saga;

import io.github.alitalhacoban.orderfulfillment.common.events.MessageEnvelope;
import io.github.alitalhacoban.orderfulfillment.common.events.MessageMetadata;
import io.github.alitalhacoban.orderfulfillment.common.events.Topics;
import io.github.alitalhacoban.orderfulfillment.common.events.command.CancelShipmentCommand;
import io.github.alitalhacoban.orderfulfillment.common.events.command.CreateShipmentCommand;
import io.github.alitalhacoban.orderfulfillment.common.events.command.ProcessPaymentCommand;
import io.github.alitalhacoban.orderfulfillment.common.events.command.RefundPaymentCommand;
import io.github.alitalhacoban.orderfulfillment.common.events.command.ReleaseStockCommand;
import io.github.alitalhacoban.orderfulfillment.common.events.command.ReserveStockCommand;
import io.github.alitalhacoban.orderfulfillment.common.events.event.OrderCancelled;
import io.github.alitalhacoban.orderfulfillment.common.events.event.OrderConfirmed;
import io.github.alitalhacoban.orderfulfillment.common.events.reply.PaymentCompleted;
import io.github.alitalhacoban.orderfulfillment.common.events.reply.PaymentFailed;
import io.github.alitalhacoban.orderfulfillment.common.events.reply.PaymentRefundFailed;
import io.github.alitalhacoban.orderfulfillment.common.events.reply.PaymentRefunded;
import io.github.alitalhacoban.orderfulfillment.common.events.reply.ShipmentCancelled;
import io.github.alitalhacoban.orderfulfillment.common.events.reply.ShipmentCreated;
import io.github.alitalhacoban.orderfulfillment.common.events.reply.ShipmentFailed;
import io.github.alitalhacoban.orderfulfillment.common.events.reply.StockReleased;
import io.github.alitalhacoban.orderfulfillment.common.events.reply.StockReservationFailed;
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
    void onStockReserved_cancelledOrder_resendsReleaseStockWithoutTransition() {
        Order order = stored(orderIn(OrderStatus.CANCELLED));

        orchestrator.onStockReserved(envelope(StockReserved.EVENT_TYPE, new StockReserved(order.getId())));

        verifyNoInteractions(orderStateMachine);
        MessageEnvelope<?> envelope = capturedEnvelope(Topics.INVENTORY_RELEASE_STOCK_COMMAND, order.getId());
        assertThat(envelope.metadata().correlationId()).isEqualTo(correlationId);
        assertThat(envelope.payload()).isEqualTo(new ReleaseStockCommand(order.getId()));
    }

    @Test
    void onStockReserved_cancellingOrder_resendsReleaseStockWithoutTransition() {
        Order order = stored(orderIn(OrderStatus.CANCELLING));

        orchestrator.onStockReserved(envelope(StockReserved.EVENT_TYPE, new StockReserved(order.getId())));

        verifyNoInteractions(orderStateMachine);
        MessageEnvelope<?> envelope = capturedEnvelope(Topics.INVENTORY_RELEASE_STOCK_COMMAND, order.getId());
        assertThat(envelope.payload()).isEqualTo(new ReleaseStockCommand(order.getId()));
    }

    @Test
    void onStockReserved_confirmedOrder_skipsWithoutCommand() {
        Order order = stored(orderIn(OrderStatus.CONFIRMED));

        orchestrator.onStockReserved(envelope(StockReserved.EVENT_TYPE, new StockReserved(order.getId())));

        verifyNoInteractions(orderStateMachine, outboxWriter);
    }

    @Test
    void onPaymentCompleted_cancellingOrder_resendsRefundPaymentWithoutTransition() {
        Order order = stored(orderIn(OrderStatus.CANCELLING));

        orchestrator.onPaymentCompleted(envelope(PaymentCompleted.EVENT_TYPE, new PaymentCompleted(order.getId())));

        verifyNoInteractions(orderStateMachine);
        MessageEnvelope<?> envelope = capturedEnvelope(Topics.PAYMENT_REFUND_PAYMENT_COMMAND, order.getId());
        assertThat(envelope.metadata().eventType()).isEqualTo(RefundPaymentCommand.EVENT_TYPE);
        assertThat(envelope.payload()).isEqualTo(new RefundPaymentCommand(order.getId()));
    }

    @Test
    void onShipmentCreated_cancelledOrder_resendsCancelShipmentWithoutStoringTrackingNumber() {
        Order order = stored(orderIn(OrderStatus.CANCELLED));

        orchestrator.onShipmentCreated(envelope(ShipmentCreated.EVENT_TYPE,
                new ShipmentCreated(order.getId(), "SHP-0123456789AB")));

        assertThat(order.getTrackingNumber()).isNull();
        verifyNoInteractions(orderStateMachine);
        MessageEnvelope<?> envelope = capturedEnvelope(Topics.SHIPPING_CANCEL_SHIPMENT_COMMAND, order.getId());
        assertThat(envelope.metadata().eventType()).isEqualTo(CancelShipmentCommand.EVENT_TYPE);
        assertThat(envelope.payload()).isEqualTo(new CancelShipmentCommand(order.getId()));
    }

    @Test
    void onShipmentCreated_cancellationFailedOrder_skipsWithoutCommand() {
        Order order = stored(orderIn(OrderStatus.CANCELLATION_FAILED));

        orchestrator.onShipmentCreated(envelope(ShipmentCreated.EVENT_TYPE,
                new ShipmentCreated(order.getId(), "SHP-0123456789AB")));

        verifyNoInteractions(orderStateMachine, outboxWriter);
    }

    @Test
    void onShipmentCancelled_cancellingOrder_writesRefundPaymentCommandWithoutTransition() {
        Order order = stored(orderIn(OrderStatus.CANCELLING));

        orchestrator.onShipmentCancelled(envelope(ShipmentCancelled.EVENT_TYPE, new ShipmentCancelled(order.getId())));

        verifyNoInteractions(orderStateMachine);
        MessageEnvelope<?> envelope = capturedEnvelope(Topics.PAYMENT_REFUND_PAYMENT_COMMAND, order.getId());
        assertThat(envelope.metadata().correlationId()).isEqualTo(correlationId);
        assertThat(envelope.payload()).isEqualTo(new RefundPaymentCommand(order.getId()));
    }

    @Test
    void onShipmentCancelled_cancelledOrder_skipsWithoutCommand() {
        Order order = stored(orderIn(OrderStatus.CANCELLED));

        orchestrator.onShipmentCancelled(envelope(ShipmentCancelled.EVENT_TYPE, new ShipmentCancelled(order.getId())));

        verifyNoInteractions(orderStateMachine, outboxWriter);
    }

    @Test
    void onTimeout_pendingOrder_movesToCancellingAndWritesReleaseStockCommand() {
        Order order = orderIn(OrderStatus.PENDING);

        orchestrator.onTimeout(order);

        verify(orderStateMachine).transition(order, OrderStatus.CANCELLING, "TIMEOUT");
        MessageEnvelope<?> envelope = capturedEnvelope(Topics.INVENTORY_RELEASE_STOCK_COMMAND, order.getId());
        assertThat(envelope.metadata().correlationId()).isEqualTo(order.getId());
        assertThat(envelope.payload()).isEqualTo(new ReleaseStockCommand(order.getId()));
    }

    @Test
    void onTimeout_stockReservedOrder_movesToCancellingAndWritesRefundPaymentCommand() {
        Order order = orderIn(OrderStatus.STOCK_RESERVED);

        orchestrator.onTimeout(order);

        verify(orderStateMachine).transition(order, OrderStatus.CANCELLING, "TIMEOUT");
        MessageEnvelope<?> envelope = capturedEnvelope(Topics.PAYMENT_REFUND_PAYMENT_COMMAND, order.getId());
        assertThat(envelope.metadata().correlationId()).isEqualTo(order.getId());
        assertThat(envelope.payload()).isEqualTo(new RefundPaymentCommand(order.getId()));
    }

    @Test
    void onTimeout_paidOrder_movesToCancellingAndWritesCancelShipmentCommand() {
        Order order = orderIn(OrderStatus.PAID);

        orchestrator.onTimeout(order);

        verify(orderStateMachine).transition(order, OrderStatus.CANCELLING, "TIMEOUT");
        MessageEnvelope<?> envelope = capturedEnvelope(Topics.SHIPPING_CANCEL_SHIPMENT_COMMAND, order.getId());
        assertThat(envelope.metadata().correlationId()).isEqualTo(order.getId());
        assertThat(envelope.payload()).isEqualTo(new CancelShipmentCommand(order.getId()));
    }

    @Test
    void onTimeout_cancellingOrder_throwsIllegalStateException() {
        Order order = orderIn(OrderStatus.CANCELLING);

        assertThatThrownBy(() -> orchestrator.onTimeout(order))
                .isInstanceOf(IllegalStateException.class);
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

    @Test
    void onStockReservationFailed_pendingOrder_cancelsWithReasonAndWritesOrderCancelled() {
        Order order = stored(orderIn(OrderStatus.PENDING));

        orchestrator.onStockReservationFailed(envelope(StockReservationFailed.EVENT_TYPE,
                new StockReservationFailed(order.getId(), StockReservationFailed.Reason.INSUFFICIENT_STOCK)));

        verify(orderStateMachine).transition(order, OrderStatus.CANCELLED, "INSUFFICIENT_STOCK");
        assertOrderCancelledWritten(order);
    }

    @Test
    void onPaymentFailed_stockReservedOrder_movesToCancellingAndWritesReleaseStockCommand() {
        Order order = stored(orderIn(OrderStatus.STOCK_RESERVED));

        orchestrator.onPaymentFailed(envelope(PaymentFailed.EVENT_TYPE,
                new PaymentFailed(order.getId(), PaymentFailed.Reason.DECLINED)));

        verify(orderStateMachine).transition(order, OrderStatus.CANCELLING, "DECLINED");
        MessageEnvelope<?> envelope = capturedEnvelope(Topics.INVENTORY_RELEASE_STOCK_COMMAND, order.getId());
        assertThat(envelope.metadata().correlationId()).isEqualTo(correlationId);
        assertThat(envelope.metadata().eventType()).isEqualTo(ReleaseStockCommand.EVENT_TYPE);
        assertThat(envelope.payload()).isEqualTo(new ReleaseStockCommand(order.getId()));
    }

    @Test
    void onShipmentFailed_paidOrder_movesToCancellingAndWritesRefundPaymentCommand() {
        Order order = stored(orderIn(OrderStatus.PAID));

        orchestrator.onShipmentFailed(envelope(ShipmentFailed.EVENT_TYPE,
                new ShipmentFailed(order.getId(), ShipmentFailed.Reason.CAPACITY_EXCEEDED)));

        verify(orderStateMachine).transition(order, OrderStatus.CANCELLING, "CAPACITY_EXCEEDED");
        MessageEnvelope<?> envelope = capturedEnvelope(Topics.PAYMENT_REFUND_PAYMENT_COMMAND, order.getId());
        assertThat(envelope.metadata().correlationId()).isEqualTo(correlationId);
        assertThat(envelope.metadata().eventType()).isEqualTo(RefundPaymentCommand.EVENT_TYPE);
        assertThat(envelope.payload()).isEqualTo(new RefundPaymentCommand(order.getId()));
    }

    @Test
    void onPaymentRefunded_cancellingOrder_writesReleaseStockCommandWithoutTransition() {
        Order order = stored(orderIn(OrderStatus.CANCELLING));

        orchestrator.onPaymentRefunded(envelope(PaymentRefunded.EVENT_TYPE, new PaymentRefunded(order.getId())));

        verifyNoInteractions(orderStateMachine);
        MessageEnvelope<?> envelope = capturedEnvelope(Topics.INVENTORY_RELEASE_STOCK_COMMAND, order.getId());
        assertThat(envelope.metadata().eventType()).isEqualTo(ReleaseStockCommand.EVENT_TYPE);
        assertThat(envelope.payload()).isEqualTo(new ReleaseStockCommand(order.getId()));
    }

    @Test
    void onPaymentRefundFailed_cancellingOrder_marksCancellationFailedWithoutReleaseStock() {
        Order order = stored(orderIn(OrderStatus.CANCELLING));

        orchestrator.onPaymentRefundFailed(envelope(PaymentRefundFailed.EVENT_TYPE,
                new PaymentRefundFailed(order.getId(), PaymentRefundFailed.Reason.DECLINED)));

        verify(orderStateMachine).transition(order, OrderStatus.CANCELLATION_FAILED, "DECLINED");
        verifyNoInteractions(outboxWriter);
    }

    @Test
    void onStockReleased_cancellingOrder_cancelsAndWritesOrderCancelled() {
        Order order = stored(orderIn(OrderStatus.CANCELLING));

        orchestrator.onStockReleased(envelope(StockReleased.EVENT_TYPE, new StockReleased(order.getId())));

        verify(orderStateMachine).transition(order, OrderStatus.CANCELLED, null);
        assertOrderCancelledWritten(order);
    }

    @Test
    void onPaymentFailed_cancellingOrder_skipsWithoutCommand() {
        Order order = stored(orderIn(OrderStatus.CANCELLING));

        orchestrator.onPaymentFailed(envelope(PaymentFailed.EVENT_TYPE,
                new PaymentFailed(order.getId(), PaymentFailed.Reason.DECLINED)));

        verifyNoInteractions(orderStateMachine, outboxWriter);
    }

    @Test
    void onPaymentRefunded_cancelledOrder_skipsWithoutCommand() {
        Order order = stored(orderIn(OrderStatus.CANCELLED));

        orchestrator.onPaymentRefunded(envelope(PaymentRefunded.EVENT_TYPE, new PaymentRefunded(order.getId())));

        verifyNoInteractions(orderStateMachine, outboxWriter);
    }

    @Test
    void onStockReleased_cancelledOrder_skipsWithoutTransition() {
        Order order = stored(orderIn(OrderStatus.CANCELLED));

        orchestrator.onStockReleased(envelope(StockReleased.EVENT_TYPE, new StockReleased(order.getId())));

        verifyNoInteractions(orderStateMachine, outboxWriter);
    }

    @Test
    void onStockReservationFailed_confirmedOrder_skipsWithoutTransition() {
        Order order = stored(orderIn(OrderStatus.CONFIRMED));

        orchestrator.onStockReservationFailed(envelope(StockReservationFailed.EVENT_TYPE,
                new StockReservationFailed(order.getId(), StockReservationFailed.Reason.PRODUCT_NOT_FOUND)));

        verifyNoInteractions(orderStateMachine, outboxWriter);
    }

    @Test
    void onShipmentFailed_nullReason_throwsInvalidMessageException() {
        assertThatThrownBy(() -> orchestrator.onShipmentFailed(
                envelope(ShipmentFailed.EVENT_TYPE, new ShipmentFailed(UUID.randomUUID(), null))))
                .isInstanceOf(InvalidMessageException.class)
                .hasMessageContaining("reason");
        verifyNoInteractions(orderRepository, orderStateMachine, outboxWriter);
    }

    @Test
    void onStockReleased_nullOrderId_throwsInvalidMessageException() {
        assertThatThrownBy(() -> orchestrator.onStockReleased(
                envelope(StockReleased.EVENT_TYPE, new StockReleased(null))))
                .isInstanceOf(InvalidMessageException.class);
        verifyNoInteractions(orderRepository, orderStateMachine, outboxWriter);
    }

    @Test
    void onPaymentRefundFailed_unknownOrder_throwsInvalidMessageException() {
        UUID orderId = UUID.randomUUID();
        when(orderRepository.findWithItemsById(orderId)).thenReturn(Optional.empty());

        assertThatThrownBy(() -> orchestrator.onPaymentRefundFailed(envelope(PaymentRefundFailed.EVENT_TYPE,
                new PaymentRefundFailed(orderId, PaymentRefundFailed.Reason.DECLINED))))
                .isInstanceOf(InvalidMessageException.class)
                .hasMessageContaining(orderId.toString());
        verifyNoInteractions(orderStateMachine, outboxWriter);
    }

    private void assertOrderCancelledWritten(Order order) {
        MessageEnvelope<?> envelope = capturedEnvelope(Topics.ORDER_ORDER_CANCELLED_EVENT, order.getId());
        assertThat(envelope.metadata().correlationId()).isEqualTo(correlationId);
        assertThat(envelope.metadata().eventType()).isEqualTo(OrderCancelled.EVENT_TYPE);
        assertThat(envelope.payload()).isEqualTo(new OrderCancelled(order.getId(), order.getCustomerId()));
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
