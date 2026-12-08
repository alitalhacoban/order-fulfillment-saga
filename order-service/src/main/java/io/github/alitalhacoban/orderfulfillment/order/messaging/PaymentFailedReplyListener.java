package io.github.alitalhacoban.orderfulfillment.order.messaging;

import io.github.alitalhacoban.orderfulfillment.common.events.Topics;
import io.github.alitalhacoban.orderfulfillment.common.events.reply.PaymentFailed;
import io.github.alitalhacoban.orderfulfillment.order.saga.OrderSagaOrchestrator;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public class PaymentFailedReplyListener {

    private final InboxProcessor inboxProcessor;
    private final OrderSagaOrchestrator orderSagaOrchestrator;

    @KafkaListener(topics = Topics.PAYMENT_PAYMENT_FAILED_REPLY)
    void onMessage(ConsumerRecord<String, String> record) {
        inboxProcessor.process(record, PaymentFailed.class, orderSagaOrchestrator::onPaymentFailed);
    }
}
