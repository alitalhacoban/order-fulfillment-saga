package io.github.alitalhacoban.orderfulfillment.notification.service;

import io.github.alitalhacoban.orderfulfillment.common.events.MessageEnvelope;
import io.github.alitalhacoban.orderfulfillment.common.events.event.OrderCancelled;
import io.github.alitalhacoban.orderfulfillment.common.events.event.OrderConfirmed;
import io.github.alitalhacoban.orderfulfillment.notification.entity.Notification;
import io.github.alitalhacoban.orderfulfillment.notification.entity.NotificationType;
import io.github.alitalhacoban.orderfulfillment.notification.exception.InvalidMessageException;
import io.github.alitalhacoban.orderfulfillment.notification.repository.NotificationRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Clock;
import java.time.Instant;
import java.util.UUID;

@Slf4j
@Service
@RequiredArgsConstructor
public class NotificationService {

    private final NotificationRepository notificationRepository;
    private final Clock clock;

    @Transactional
    public void notifyOrderConfirmed(MessageEnvelope<OrderConfirmed> envelope) {
        OrderConfirmed event = envelope.payload();
        if (event.orderId() == null || event.customerId() == null || event.trackingNumber() == null) {
            throw new InvalidMessageException("OrderConfirmed requires orderId, customerId and trackingNumber");
        }
        send(event.orderId(), event.customerId(), NotificationType.ORDER_CONFIRMED,
                "Your order " + event.orderId() + " is confirmed. Tracking number: " + event.trackingNumber());
    }

    @Transactional
    public void notifyOrderCancelled(MessageEnvelope<OrderCancelled> envelope) {
        OrderCancelled event = envelope.payload();
        if (event.orderId() == null || event.customerId() == null) {
            throw new InvalidMessageException("OrderCancelled requires orderId and customerId");
        }
        send(event.orderId(), event.customerId(), NotificationType.ORDER_CANCELLED,
                "Your order " + event.orderId() + " has been cancelled.");
    }

    private void send(UUID orderId, UUID customerId, NotificationType type, String message) {
        notificationRepository.save(Notification.create(orderId, customerId, type, message, Instant.now(clock)));
        log.info("Notification {} for customer {}: {}", type, customerId, message);
    }
}
