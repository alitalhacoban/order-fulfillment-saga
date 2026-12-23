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
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.Clock;
import java.util.Optional;
import java.util.UUID;

@Slf4j
@Component
@RequiredArgsConstructor
public class OrderSagaOrchestrator {

    static final String ORDER_AGGREGATE_TYPE = "Order";
    static final String TIMEOUT_REASON = "TIMEOUT";

    private final OrderRepository orderRepository;
    private final OrderStateMachine orderStateMachine;
    private final OutboxWriter outboxWriter;
    private final OrderMapper orderMapper;
    private final Clock clock;

    @Transactional
    public void start(Order order) {
        orderStateMachine.start(order);
        send(order.getId(), order.getId(), Topics.INVENTORY_RESERVE_STOCK_COMMAND,
                ReserveStockCommand.EVENT_TYPE, orderMapper.toReserveStockCommand(order));
    }

    @Transactional
    public void onStockReserved(MessageEnvelope<StockReserved> envelope) {
        Order order = findOrder(envelope, envelope.payload().orderId());
        UUID correlationId = envelope.metadata().correlationId();
        if (order.getStatus() == OrderStatus.PENDING) {
            orderStateMachine.transition(order, OrderStatus.STOCK_RESERVED, null);
            send(order.getId(), correlationId, Topics.PAYMENT_PROCESS_PAYMENT_COMMAND,
                    ProcessPaymentCommand.EVENT_TYPE, orderMapper.toProcessPaymentCommand(order));
        } else if (isCancelled(order)) {
            logLateReply(envelope, order);
            sendReleaseStock(order, correlationId);
        } else {
            logIgnored(envelope, order, OrderStatus.PENDING);
        }
    }

    @Transactional
    public void onPaymentCompleted(MessageEnvelope<PaymentCompleted> envelope) {
        Order order = findOrder(envelope, envelope.payload().orderId());
        UUID correlationId = envelope.metadata().correlationId();
        if (order.getStatus() == OrderStatus.STOCK_RESERVED) {
            orderStateMachine.transition(order, OrderStatus.PAID, null);
            send(order.getId(), correlationId, Topics.SHIPPING_CREATE_SHIPMENT_COMMAND,
                    CreateShipmentCommand.EVENT_TYPE, orderMapper.toCreateShipmentCommand(order));
        } else if (isCancelled(order)) {
            logLateReply(envelope, order);
            sendRefundPayment(order, correlationId);
        } else {
            logIgnored(envelope, order, OrderStatus.STOCK_RESERVED);
        }
    }

    @Transactional
    public void onShipmentCreated(MessageEnvelope<ShipmentCreated> envelope) {
        ShipmentCreated reply = envelope.payload();
        if (reply.trackingNumber() == null) {
            throw new InvalidMessageException("ShipmentCreated requires trackingNumber");
        }
        Order order = findOrder(envelope, reply.orderId());
        UUID correlationId = envelope.metadata().correlationId();
        if (order.getStatus() == OrderStatus.PAID) {
            order.setTrackingNumber(reply.trackingNumber());
            orderStateMachine.transition(order, OrderStatus.CONFIRMED, null);
            send(order.getId(), correlationId, Topics.ORDER_ORDER_CONFIRMED_EVENT,
                    OrderConfirmed.EVENT_TYPE, orderMapper.toOrderConfirmed(order));
        } else if (isCancelled(order)) {
            logLateReply(envelope, order);
            sendCancelShipment(order, correlationId);
        } else {
            logIgnored(envelope, order, OrderStatus.PAID);
        }
    }

    @Transactional
    public void onStockReservationFailed(MessageEnvelope<StockReservationFailed> envelope) {
        StockReservationFailed reply = envelope.payload();
        String reason = requireReason(envelope, reply.reason());
        findOrderInStatus(envelope, reply.orderId(), OrderStatus.PENDING).ifPresent(order ->
                cancel(order, reason, envelope.metadata().correlationId()));
    }

    @Transactional
    public void onPaymentFailed(MessageEnvelope<PaymentFailed> envelope) {
        PaymentFailed reply = envelope.payload();
        String reason = requireReason(envelope, reply.reason());
        findOrderInStatus(envelope, reply.orderId(), OrderStatus.STOCK_RESERVED).ifPresent(order -> {
            orderStateMachine.transition(order, OrderStatus.CANCELLING, reason);
            sendReleaseStock(order, envelope.metadata().correlationId());
        });
    }

    @Transactional
    public void onShipmentFailed(MessageEnvelope<ShipmentFailed> envelope) {
        ShipmentFailed reply = envelope.payload();
        String reason = requireReason(envelope, reply.reason());
        findOrderInStatus(envelope, reply.orderId(), OrderStatus.PAID).ifPresent(order -> {
            orderStateMachine.transition(order, OrderStatus.CANCELLING, reason);
            sendRefundPayment(order, envelope.metadata().correlationId());
        });
    }

    @Transactional
    public void onShipmentCancelled(MessageEnvelope<ShipmentCancelled> envelope) {
        findOrderInStatus(envelope, envelope.payload().orderId(), OrderStatus.CANCELLING)
                .ifPresent(order -> sendRefundPayment(order, envelope.metadata().correlationId()));
    }

    @Transactional
    public void onPaymentRefunded(MessageEnvelope<PaymentRefunded> envelope) {
        findOrderInStatus(envelope, envelope.payload().orderId(), OrderStatus.CANCELLING)
                .ifPresent(order -> sendReleaseStock(order, envelope.metadata().correlationId()));
    }

    @Transactional
    public void onPaymentRefundFailed(MessageEnvelope<PaymentRefundFailed> envelope) {
        PaymentRefundFailed reply = envelope.payload();
        String reason = requireReason(envelope, reply.reason());
        findOrderInStatus(envelope, reply.orderId(), OrderStatus.CANCELLING).ifPresent(order ->
                orderStateMachine.transition(order, OrderStatus.CANCELLATION_FAILED, reason));
    }

    @Transactional
    public void onStockReleased(MessageEnvelope<StockReleased> envelope) {
        findOrderInStatus(envelope, envelope.payload().orderId(), OrderStatus.CANCELLING).ifPresent(order ->
                cancel(order, null, envelope.metadata().correlationId()));
    }

    @Transactional
    public void onTimeout(Order order) {
        OrderStatus timedOutStatus = order.getStatus();
        switch (timedOutStatus) {
            case PENDING -> sendReleaseStock(order, order.getId());
            case STOCK_RESERVED -> sendRefundPayment(order, order.getId());
            case PAID -> sendCancelShipment(order, order.getId());
            default -> throw new IllegalStateException(
                    "Order " + order.getId() + " in status " + timedOutStatus + " cannot time out");
        }
        orderStateMachine.transition(order, OrderStatus.CANCELLING, TIMEOUT_REASON);
        log.warn("Order {} timed out in status {}, compensation started", order.getId(), timedOutStatus);
    }

    private void cancel(Order order, String reason, UUID correlationId) {
        orderStateMachine.transition(order, OrderStatus.CANCELLED, reason);
        send(order.getId(), correlationId, Topics.ORDER_ORDER_CANCELLED_EVENT,
                OrderCancelled.EVENT_TYPE, orderMapper.toOrderCancelled(order));
    }

    private boolean isCancelled(Order order) {
        return order.getStatus() == OrderStatus.CANCELLING || order.getStatus() == OrderStatus.CANCELLED;
    }

    private String requireReason(MessageEnvelope<?> envelope, Enum<?> reason) {
        if (reason == null) {
            throw new InvalidMessageException(envelope.metadata().eventType() + " requires reason");
        }
        return reason.name();
    }

    private void sendReleaseStock(Order order, UUID correlationId) {
        send(order.getId(), correlationId, Topics.INVENTORY_RELEASE_STOCK_COMMAND,
                ReleaseStockCommand.EVENT_TYPE, orderMapper.toReleaseStockCommand(order));
    }

    private void sendRefundPayment(Order order, UUID correlationId) {
        send(order.getId(), correlationId, Topics.PAYMENT_REFUND_PAYMENT_COMMAND,
                RefundPaymentCommand.EVENT_TYPE, orderMapper.toRefundPaymentCommand(order));
    }

    private void sendCancelShipment(Order order, UUID correlationId) {
        send(order.getId(), correlationId, Topics.SHIPPING_CANCEL_SHIPMENT_COMMAND,
                CancelShipmentCommand.EVENT_TYPE, orderMapper.toCancelShipmentCommand(order));
    }

    private Optional<Order> findOrderInStatus(MessageEnvelope<?> envelope, UUID orderId, OrderStatus expected) {
        Order order = findOrder(envelope, orderId);
        if (order.getStatus() != expected) {
            logIgnored(envelope, order, expected);
            return Optional.empty();
        }
        return Optional.of(order);
    }

    private Order findOrder(MessageEnvelope<?> envelope, UUID orderId) {
        String eventType = envelope.metadata().eventType();
        if (orderId == null) {
            throw new InvalidMessageException(eventType + " requires orderId");
        }
        return orderRepository.findWithItemsById(orderId)
                .orElseThrow(() -> new InvalidMessageException(eventType + " refers to unknown order " + orderId));
    }

    private void logIgnored(MessageEnvelope<?> envelope, Order order, OrderStatus expected) {
        log.warn("Ignoring {} for order {} in status {}, expected {}",
                envelope.metadata().eventType(), order.getId(), order.getStatus(), expected);
    }

    private void logLateReply(MessageEnvelope<?> envelope, Order order) {
        log.warn("Late {} for order {} in status {}, sending compensation again",
                envelope.metadata().eventType(), order.getId(), order.getStatus());
    }

    private void send(UUID orderId, UUID correlationId, String topic, String eventType, Object payload) {
        MessageMetadata metadata = MessageMetadata.create(correlationId, eventType, clock);
        outboxWriter.save(topic, ORDER_AGGREGATE_TYPE, orderId, new MessageEnvelope<>(metadata, payload));
    }
}
