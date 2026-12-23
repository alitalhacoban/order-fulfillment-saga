package io.github.alitalhacoban.orderfulfillment.notification.service;

import io.github.alitalhacoban.orderfulfillment.common.events.MessageEnvelope;
import io.github.alitalhacoban.orderfulfillment.common.events.MessageMetadata;
import io.github.alitalhacoban.orderfulfillment.common.events.event.OrderCancelled;
import io.github.alitalhacoban.orderfulfillment.common.events.event.OrderConfirmed;
import io.github.alitalhacoban.orderfulfillment.notification.entity.Notification;
import io.github.alitalhacoban.orderfulfillment.notification.entity.NotificationType;
import io.github.alitalhacoban.orderfulfillment.notification.exception.InvalidMessageException;
import io.github.alitalhacoban.orderfulfillment.notification.repository.NotificationRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.UUID;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

@ExtendWith(MockitoExtension.class)
class NotificationServiceTest {

    private static final Instant NOW = Instant.parse("2026-12-23T12:00:00Z");
    private static final UUID ORDER_ID = UUID.randomUUID();
    private static final UUID CUSTOMER_ID = UUID.randomUUID();

    @Mock
    private NotificationRepository notificationRepository;

    private NotificationService notificationService;

    @BeforeEach
    void setUp() {
        notificationService = new NotificationService(notificationRepository, Clock.fixed(NOW, ZoneOffset.UTC));
    }

    @Test
    void notifyOrderConfirmed_validEvent_savesNotificationWithTrackingNumber() {
        notificationService.notifyOrderConfirmed(envelope(OrderConfirmed.EVENT_TYPE,
                new OrderConfirmed(ORDER_ID, CUSTOMER_ID, "SHP-0123456789AB")));

        assertSaved(NotificationType.ORDER_CONFIRMED,
                "Your order " + ORDER_ID + " is confirmed. Tracking number: SHP-0123456789AB");
    }

    @Test
    void notifyOrderCancelled_validEvent_savesNotification() {
        notificationService.notifyOrderCancelled(envelope(OrderCancelled.EVENT_TYPE,
                new OrderCancelled(ORDER_ID, CUSTOMER_ID)));

        assertSaved(NotificationType.ORDER_CANCELLED, "Your order " + ORDER_ID + " has been cancelled.");
    }

    @ParameterizedTest
    @MethodSource("incompleteConfirmedEvents")
    void notifyOrderConfirmed_missingField_throwsInvalidMessageException(OrderConfirmed event) {
        assertThatThrownBy(() -> notificationService.notifyOrderConfirmed(envelope(OrderConfirmed.EVENT_TYPE, event)))
                .isInstanceOf(InvalidMessageException.class);
        verifyNoInteractions(notificationRepository);
    }

    @ParameterizedTest
    @MethodSource("incompleteCancelledEvents")
    void notifyOrderCancelled_missingField_throwsInvalidMessageException(OrderCancelled event) {
        assertThatThrownBy(() -> notificationService.notifyOrderCancelled(envelope(OrderCancelled.EVENT_TYPE, event)))
                .isInstanceOf(InvalidMessageException.class);
        verifyNoInteractions(notificationRepository);
    }

    static Stream<OrderConfirmed> incompleteConfirmedEvents() {
        return Stream.of(
                new OrderConfirmed(null, CUSTOMER_ID, "SHP-0123456789AB"),
                new OrderConfirmed(ORDER_ID, null, "SHP-0123456789AB"),
                new OrderConfirmed(ORDER_ID, CUSTOMER_ID, null));
    }

    static Stream<OrderCancelled> incompleteCancelledEvents() {
        return Stream.of(new OrderCancelled(null, CUSTOMER_ID), new OrderCancelled(ORDER_ID, null));
    }

    private void assertSaved(NotificationType type, String message) {
        ArgumentCaptor<Notification> captor = ArgumentCaptor.forClass(Notification.class);
        verify(notificationRepository).save(captor.capture());
        Notification notification = captor.getValue();
        assertThat(notification.getId()).isNotNull();
        assertThat(notification.getOrderId()).isEqualTo(ORDER_ID);
        assertThat(notification.getCustomerId()).isEqualTo(CUSTOMER_ID);
        assertThat(notification.getType()).isEqualTo(type);
        assertThat(notification.getMessage()).isEqualTo(message);
        assertThat(notification.getCreatedAt()).isEqualTo(NOW);
    }

    private <T> MessageEnvelope<T> envelope(String eventType, T payload) {
        return new MessageEnvelope<>(new MessageMetadata(UUID.randomUUID(), ORDER_ID, eventType, NOW), payload);
    }
}
