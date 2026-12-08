package io.github.alitalhacoban.orderfulfillment.order.messaging;

import io.github.alitalhacoban.orderfulfillment.common.events.Topics;
import io.github.alitalhacoban.orderfulfillment.common.events.reply.StockReserved;
import io.github.alitalhacoban.orderfulfillment.order.saga.OrderSagaOrchestrator;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public class StockReservedReplyListener {

    private final InboxProcessor inboxProcessor;
    private final OrderSagaOrchestrator orderSagaOrchestrator;

    @KafkaListener(topics = Topics.INVENTORY_STOCK_RESERVED_REPLY)
    void onMessage(ConsumerRecord<String, String> record) {
        inboxProcessor.process(record, StockReserved.class, orderSagaOrchestrator::onStockReserved);
    }
}
