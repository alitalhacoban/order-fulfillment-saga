package io.github.alitalhacoban.orderfulfillment.order.saga;

import io.github.alitalhacoban.orderfulfillment.common.events.MessageEnvelope;
import io.github.alitalhacoban.orderfulfillment.common.events.MessageMetadata;
import io.github.alitalhacoban.orderfulfillment.common.events.Topics;
import io.github.alitalhacoban.orderfulfillment.common.events.command.CreateShipmentCommand;
import io.github.alitalhacoban.orderfulfillment.common.events.command.ProcessPaymentCommand;
import io.github.alitalhacoban.orderfulfillment.common.events.command.RefundPaymentCommand;
import io.github.alitalhacoban.orderfulfillment.common.events.command.ReleaseStockCommand;
import io.github.alitalhacoban.orderfulfillment.common.events.command.ReserveStockCommand;
import io.github.alitalhacoban.orderfulfillment.common.events.event.OrderConfirmed;
import io.github.alitalhacoban.orderfulfillment.common.events.reply.PaymentCompleted;
import io.github.alitalhacoban.orderfulfillment.common.events.reply.PaymentFailed;
import io.github.alitalhacoban.orderfulfillment.common.events.reply.PaymentRefundFailed;
import io.github.alitalhacoban.orderfulfillment.common.events.reply.PaymentRefunded;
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
        findOrderInStatus(envelope, envelope.payload().orderId(), OrderStatus.PENDING).ifPresent(order -> {
            orderStateMachine.transition(order, OrderStatus.STOCK_RESERVED, null);
            send(order.getId(), envelope.metadata().correlationId(), Topics.PAYMENT_PROCESS_PAYMENT_COMMAND,
                    ProcessPaymentCommand.EVENT_TYPE, orderMapper.toProcessPaymentCommand(order));
        });
    }

    @Transactional
    public void onPaymentCompleted(MessageEnvelope<PaymentCompleted> envelope) {
        findOrderInStatus(envelope, envelope.payload().orderId(), OrderStatus.STOCK_RESERVED).ifPresent(order -> {
            orderStateMachine.transition(order, OrderStatus.PAID, null);
            send(order.getId(), envelope.metadata().correlationId(), Topics.SHIPPING_CREATE_SHIPMENT_COMMAND,
                    CreateShipmentCommand.EVENT_TYPE, orderMapper.toCreateShipmentCommand(order));
        });
    }

    @Transactional
    public void onShipmentCreated(MessageEnvelope<ShipmentCreated> envelope) {
        ShipmentCreated reply = envelope.payload();
        if (reply.trackingNumber() == null) {
            throw new InvalidMessageException("ShipmentCreated requires trackingNumber");
        }
        findOrderInStatus(envelope, reply.orderId(), OrderStatus.PAID).ifPresent(order -> {
            order.setTrackingNumber(reply.trackingNumber());
            orderStateMachine.transition(order, OrderStatus.CONFIRMED, null);
            send(order.getId(), envelope.metadata().correlationId(), Topics.ORDER_ORDER_CONFIRMED_EVENT,
                    OrderConfirmed.EVENT_TYPE, orderMapper.toOrderConfirmed(order));
        });
    }

    @Transactional
    public void onStockReservationFailed(MessageEnvelope<StockReservationFailed> envelope) {
        StockReservationFailed reply = envelope.payload();
        String reason = requireReason(envelope, reply.reason());
        findOrderInStatus(envelope, reply.orderId(), OrderStatus.PENDING).ifPresent(order ->
                orderStateMachine.transition(order, OrderStatus.CANCELLED, reason));
    }

    @Transactional
    public void onPaymentFailed(MessageEnvelope<PaymentFailed> envelope) {
        PaymentFailed reply = envelope.payload();
        String reason = requireReason(envelope, reply.reason());
        findOrderInStatus(envelope, reply.orderId(), OrderStatus.STOCK_RESERVED).ifPresent(order -> {
            orderStateMachine.transition(order, OrderStatus.CANCELLING, reason);
            sendReleaseStock(order, envelope);
        });
    }

    @Transactional
    public void onShipmentFailed(MessageEnvelope<ShipmentFailed> envelope) {
        ShipmentFailed reply = envelope.payload();
        String reason = requireReason(envelope, reply.reason());
        findOrderInStatus(envelope, reply.orderId(), OrderStatus.PAID).ifPresent(order -> {
            orderStateMachine.transition(order, OrderStatus.CANCELLING, reason);
            send(order.getId(), envelope.metadata().correlationId(), Topics.PAYMENT_REFUND_PAYMENT_COMMAND,
                    RefundPaymentCommand.EVENT_TYPE, orderMapper.toRefundPaymentCommand(order));
        });
    }

    @Transactional
    public void onPaymentRefunded(MessageEnvelope<PaymentRefunded> envelope) {
        findOrderInStatus(envelope, envelope.payload().orderId(), OrderStatus.CANCELLING)
                .ifPresent(order -> sendReleaseStock(order, envelope));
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
                orderStateMachine.transition(order, OrderStatus.CANCELLED, null));
    }

    private String requireReason(MessageEnvelope<?> envelope, Enum<?> reason) {
        if (reason == null) {
            throw new InvalidMessageException(envelope.metadata().eventType() + " requires reason");
        }
        return reason.name();
    }

    private void sendReleaseStock(Order order, MessageEnvelope<?> envelope) {
        send(order.getId(), envelope.metadata().correlationId(), Topics.INVENTORY_RELEASE_STOCK_COMMAND,
                ReleaseStockCommand.EVENT_TYPE, orderMapper.toReleaseStockCommand(order));
    }

    private Optional<Order> findOrderInStatus(MessageEnvelope<?> envelope, UUID orderId, OrderStatus expected) {
        String eventType = envelope.metadata().eventType();
        if (orderId == null) {
            throw new InvalidMessageException(eventType + " requires orderId");
        }
        Order order = orderRepository.findWithItemsById(orderId)
                .orElseThrow(() -> new InvalidMessageException(eventType + " refers to unknown order " + orderId));
        if (order.getStatus() != expected) {
            log.warn("Ignoring {} for order {} in status {}, expected {}",
                    eventType, orderId, order.getStatus(), expected);
            return Optional.empty();
        }
        return Optional.of(order);
    }

    private void send(UUID orderId, UUID correlationId, String topic, String eventType, Object payload) {
        MessageMetadata metadata = MessageMetadata.create(correlationId, eventType, clock);
        outboxWriter.save(topic, ORDER_AGGREGATE_TYPE, orderId, new MessageEnvelope<>(metadata, payload));
    }
}
