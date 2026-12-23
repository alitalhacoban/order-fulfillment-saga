package io.github.alitalhacoban.orderfulfillment.notification.messaging;

import io.github.alitalhacoban.orderfulfillment.common.events.MessageHeaderNames;
import io.github.alitalhacoban.orderfulfillment.common.events.Topics;
import io.github.alitalhacoban.orderfulfillment.common.events.event.OrderCancelled;
import io.github.alitalhacoban.orderfulfillment.common.events.event.OrderConfirmed;
import io.github.alitalhacoban.orderfulfillment.notification.TestcontainersConfiguration;
import io.github.alitalhacoban.orderfulfillment.notification.entity.Notification;
import io.github.alitalhacoban.orderfulfillment.notification.entity.NotificationType;
import io.github.alitalhacoban.orderfulfillment.notification.repository.InboxMessageRepository;
import io.github.alitalhacoban.orderfulfillment.notification.repository.NotificationRepository;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Import({TestcontainersConfiguration.class, OrderEventsIntegrationTest.TopicConfiguration.class})
@SpringBootTest
class OrderEventsIntegrationTest {

    private static final String TRACKING_NUMBER = "SHP-0123456789AB";

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private NotificationRepository notificationRepository;

    @Autowired
    private InboxMessageRepository inboxMessageRepository;

    @Autowired
    private OrderConfirmedEventListener orderConfirmedEventListener;

    @Autowired
    private JsonMapper jsonMapper;

    @Test
    void orderConfirmed_validEvent_storesNotification() throws Exception {
        UUID orderId = UUID.randomUUID();
        UUID customerId = UUID.randomUUID();

        send(Topics.ORDER_ORDER_CONFIRMED_EVENT, UUID.randomUUID(), orderId, OrderConfirmed.EVENT_TYPE,
                new OrderConfirmed(orderId, customerId, TRACKING_NUMBER));

        Notification notification = awaitNotification(orderId);
        assertThat(notification.getType()).isEqualTo(NotificationType.ORDER_CONFIRMED);
        assertThat(notification.getCustomerId()).isEqualTo(customerId);
        assertThat(notification.getMessage()).contains(orderId.toString(), TRACKING_NUMBER);
        assertThat(notification.getCreatedAt()).isNotNull();
    }

    @Test
    void orderCancelled_validEvent_storesNotification() throws Exception {
        UUID orderId = UUID.randomUUID();
        UUID customerId = UUID.randomUUID();

        send(Topics.ORDER_ORDER_CANCELLED_EVENT, UUID.randomUUID(), orderId, OrderCancelled.EVENT_TYPE,
                new OrderCancelled(orderId, customerId));

        Notification notification = awaitNotification(orderId);
        assertThat(notification.getType()).isEqualTo(NotificationType.ORDER_CANCELLED);
        assertThat(notification.getCustomerId()).isEqualTo(customerId);
    }

    @Test
    void orderConfirmed_duplicateDelivery_storesOneNotification() throws Exception {
        UUID orderId = UUID.randomUUID();
        UUID messageId = UUID.randomUUID();
        OrderConfirmed event = new OrderConfirmed(orderId, UUID.randomUUID(), TRACKING_NUMBER);
        UUID markerOrderId = UUID.randomUUID();

        send(Topics.ORDER_ORDER_CONFIRMED_EVENT, messageId, orderId, OrderConfirmed.EVENT_TYPE, event);
        send(Topics.ORDER_ORDER_CONFIRMED_EVENT, messageId, orderId, OrderConfirmed.EVENT_TYPE, event);
        send(Topics.ORDER_ORDER_CONFIRMED_EVENT, UUID.randomUUID(), orderId, OrderConfirmed.EVENT_TYPE,
                new OrderConfirmed(markerOrderId, UUID.randomUUID(), TRACKING_NUMBER));

        awaitNotification(markerOrderId);
        assertThat(notificationsOf(orderId)).hasSize(1);
        assertThat(inboxMessageRepository.existsById(messageId)).isTrue();
    }

    @Test
    void orderConfirmed_sameOrderWithNewMessageId_violatesUniqueConstraintAndRollsBackInbox() throws Exception {
        UUID orderId = UUID.randomUUID();
        UUID secondMessageId = UUID.randomUUID();
        OrderConfirmed event = new OrderConfirmed(orderId, UUID.randomUUID(), TRACKING_NUMBER);
        orderConfirmedEventListener.onMessage(consumerRecord(UUID.randomUUID(), orderId, event));

        assertThatThrownBy(() -> orderConfirmedEventListener.onMessage(consumerRecord(secondMessageId, orderId, event)))
                .isInstanceOf(DataIntegrityViolationException.class);

        assertThat(notificationsOf(orderId)).hasSize(1);
        assertThat(inboxMessageRepository.existsById(secondMessageId)).isFalse();
    }

    private ConsumerRecord<String, String> consumerRecord(UUID messageId, UUID orderId, OrderConfirmed event) {
        ProducerRecord<String, String> source = producerRecord(
                Topics.ORDER_ORDER_CONFIRMED_EVENT, messageId, orderId, OrderConfirmed.EVENT_TYPE, event);
        ConsumerRecord<String, String> record =
                new ConsumerRecord<>(source.topic(), 0, 0L, source.key(), source.value());
        source.headers().forEach(record.headers()::add);
        return record;
    }

    private void send(String topic, UUID messageId, UUID orderId, String eventType, Object payload) throws Exception {
        kafkaTemplate.send(producerRecord(topic, messageId, orderId, eventType, payload)).get(10, TimeUnit.SECONDS);
    }

    private ProducerRecord<String, String> producerRecord(
            String topic, UUID messageId, UUID orderId, String eventType, Object payload) {
        ProducerRecord<String, String> record =
                new ProducerRecord<>(topic, orderId.toString(), jsonMapper.writeValueAsString(payload));
        header(record, MessageHeaderNames.MESSAGE_ID, messageId.toString());
        header(record, MessageHeaderNames.CORRELATION_ID, orderId.toString());
        header(record, MessageHeaderNames.EVENT_TYPE, eventType);
        header(record, MessageHeaderNames.OCCURRED_AT, Instant.now().toString());
        return record;
    }

    private void header(ProducerRecord<String, String> record, String name, String value) {
        record.headers().add(name, value.getBytes(StandardCharsets.UTF_8));
    }

    private Notification awaitNotification(UUID orderId) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (notificationsOf(orderId).isEmpty() && System.nanoTime() < deadline) {
            Thread.sleep(100);
        }
        assertThat(notificationsOf(orderId)).hasSize(1);
        return notificationsOf(orderId).getFirst();
    }

    private List<Notification> notificationsOf(UUID orderId) {
        return notificationRepository.findAll().stream()
                .filter(notification -> notification.getOrderId().equals(orderId))
                .toList();
    }

    @TestConfiguration(proxyBeanMethods = false)
    static class TopicConfiguration {

        @Bean
        NewTopic orderConfirmedEventTopic() {
            return TopicBuilder.name(Topics.ORDER_ORDER_CONFIRMED_EVENT).partitions(3).replicas(1).build();
        }

        @Bean
        NewTopic orderCancelledEventTopic() {
            return TopicBuilder.name(Topics.ORDER_ORDER_CANCELLED_EVENT).partitions(3).replicas(1).build();
        }
    }
}
