package io.github.alitalhacoban.orderfulfillment.payment.messaging;

import io.github.alitalhacoban.orderfulfillment.common.events.Topics;
import io.github.alitalhacoban.orderfulfillment.common.events.command.ProcessPaymentCommand;
import io.github.alitalhacoban.orderfulfillment.payment.service.PaymentService;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public class ProcessPaymentCommandListener {

    private final InboxProcessor inboxProcessor;
    private final PaymentService paymentService;

    @KafkaListener(topics = Topics.PAYMENT_PROCESS_PAYMENT_COMMAND)
    void onMessage(ConsumerRecord<String, String> record) {
        inboxProcessor.process(record, ProcessPaymentCommand.class, paymentService::process);
    }
}
