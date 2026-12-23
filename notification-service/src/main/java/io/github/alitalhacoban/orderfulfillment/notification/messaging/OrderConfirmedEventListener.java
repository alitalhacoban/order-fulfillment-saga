package io.github.alitalhacoban.orderfulfillment.notification.messaging;

import io.github.alitalhacoban.orderfulfillment.common.events.Topics;
import io.github.alitalhacoban.orderfulfillment.common.events.event.OrderConfirmed;
import io.github.alitalhacoban.orderfulfillment.notification.service.NotificationService;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public class OrderConfirmedEventListener {

    private final InboxProcessor inboxProcessor;
    private final NotificationService notificationService;

    @KafkaListener(topics = Topics.ORDER_ORDER_CONFIRMED_EVENT)
    void onMessage(ConsumerRecord<String, String> record) {
        inboxProcessor.process(record, OrderConfirmed.class, notificationService::notifyOrderConfirmed);
    }
}
