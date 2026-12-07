package io.github.alitalhacoban.orderfulfillment.inventory.messaging;

import io.github.alitalhacoban.orderfulfillment.common.events.Topics;
import io.github.alitalhacoban.orderfulfillment.common.events.command.ReserveStockCommand;
import io.github.alitalhacoban.orderfulfillment.inventory.service.StockReservationService;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public class ReserveStockCommandListener {

    private final InboxProcessor inboxProcessor;
    private final StockReservationService stockReservationService;

    @KafkaListener(topics = Topics.INVENTORY_RESERVE_STOCK_COMMAND)
    void onMessage(ConsumerRecord<String, String> record) {
        inboxProcessor.process(record, ReserveStockCommand.class, stockReservationService::reserve);
    }
}
