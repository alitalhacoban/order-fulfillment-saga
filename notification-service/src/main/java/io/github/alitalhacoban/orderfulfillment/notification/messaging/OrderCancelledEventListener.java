package io.github.alitalhacoban.orderfulfillment.notification.messaging;

import io.github.alitalhacoban.orderfulfillment.common.events.Topics;
import io.github.alitalhacoban.orderfulfillment.common.events.event.OrderCancelled;
import io.github.alitalhacoban.orderfulfillment.notification.service.NotificationService;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public class OrderCancelledEventListener {

    private final InboxProcessor inboxProcessor;
    private final NotificationService notificationService;

    @KafkaListener(topics = Topics.ORDER_ORDER_CANCELLED_EVENT)
    void onMessage(ConsumerRecord<String, String> record) {
        inboxProcessor.process(record, OrderCancelled.class, notificationService::notifyOrderCancelled);
    }
}
